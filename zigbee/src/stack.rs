//! The runtime object an application spawns its tasks against.

use core::future::Future;
use core::pin::pin;
use core::task::Poll;
use core::task::ready;

use embedded_hal_async::delay::DelayNs;
use zigbee_base_device_behavior::BaseDeviceBehavior;
use zigbee_core::nwk::frame::command::network_status::NetworkStatusCode;
use zigbee_core::nwk::nib;
use zigbee_core::nwk::nlme::KeepaliveMethod;
use zigbee_core::nwk::nlme::NetworkError;
use zigbee_core::nwk::nlme::Nlme;
use zigbee_core::nwk::nlme::management::NlmeJoinConfirm;
use zigbee_core::nwk::nlme::management::NlmeJoinStatus;
use zigbee_core::nwk::nlme::management::NlmeNwkStatusIndication;
use zigbee_core::storage::NoStorage;
use zigbee_core::storage::StorageDriver;
use zigbee_core::zdo::ClusterRequestHandler;
use zigbee_core::zdo::ZigbeeDevice;
use zigbee_mac::mlme::Mlme;
use zigbee_types::ShortAddress;
use zigbee_types::sync::with_timeout;

use crate::config::StackConfig;

/// How [`Stack::commission`] got the device onto the network.
#[derive(Debug)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Commissioned {
    /// The device rejoined the network it was already on (BDB 7.1).
    Rejoined(NlmeJoinConfirm),
    /// The device joined and was commissioned from scratch (BDB 8.2).
    Steered(NlmeJoinConfirm),
    /// Neither rejoining nor steering got the device onto a network.
    Failed(NlmeJoinStatus),
}

/// Why [`Stack::run`] returned: the device is off the network and could not
/// get back on by itself.
#[derive(Debug)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum StackStopped {
    /// Commissioning could not put the device onto a network (BDB 8.2).
    Commissioning(NlmeJoinStatus),
    /// The network was lost and no rejoin got the device back (3.6.10.10).
    Rejoin(NlmeJoinStatus),
    /// Another device removed this one from the network for good (3.6.1.10.3,
    /// 2.4.3.3.5). The Trust Center link keys are still held; clear them with
    /// [`Stack::forget_network`].
    Left,
    /// A layer below reported an error.
    Error(NetworkError),
}

/// The running stack: the device, its configuration, the cluster handler
/// answering inbound requests, and where state is persisted.
///
/// Build it once, keep it alive for the program (a `StaticCell` does), and
/// spawn [`Self::run`] in a task; every other task borrows the same instance
/// to talk to the network.
pub struct Stack<'d, M, H, S = NoStorage> {
    device: ZigbeeDevice<M>,
    config: StackConfig<'d>,
    handler: H,
    storage: S,
    bdb: BaseDeviceBehavior,
}

impl<'d, M, H, S> Stack<'d, M, H, S>
where
    M: Mlme,
    H: ClusterRequestHandler,
    S: StorageDriver,
{
    /// Build the stack on top of a MAC.
    ///
    /// The information bases must already be restored (`zigbee_core::storage`),
    /// because the NWK layer reads them here.
    pub fn new(mac: M, config: StackConfig<'d>, handler: H, storage: S) -> Self {
        let device = ZigbeeDevice::new(config.zdo(), Nlme::new(mac));
        let bdb = BaseDeviceBehavior::new(config.zdo());
        bdb.set_tc_link_key_exchange(config.device().tc_link_key_exchange);
        Self {
            device,
            config,
            handler,
            storage,
            bdb,
        }
    }

    /// Run the stack: get onto the network, then stay on it.
    ///
    /// Commissions the device first (resume, rejoin, or steer onto the
    /// configured network), then keeps the parent link alive, all while
    /// receiving and dispatching inbound frames and persisting
    /// information-base changes. The application only has to spawn this.
    ///
    /// Returns when the device is off the network and cannot get back on, so
    /// the caller can decide between re-commissioning and a reset; use
    /// [`Self::wait_until_joined`] to learn when the device is on the network
    /// instead of waiting for this.
    pub async fn run<D: DelayNs + Clone>(&self, delay: D) -> StackStopped {
        self.resume().await;
        let mut rx_delay = delay.clone();
        let mut main_delay = delay;

        // the receive loop has to run during commissioning: it idles until the
        // join completes, then delivers the Trust Center's replies
        let receive = async { self.rx_loop(&mut rx_delay).await };
        let persist = self.storage.run();
        let network = async {
            match self.commission(&mut main_delay).await {
                Ok(Commissioned::Rejoined(_) | Commissioned::Steered(_)) => (),
                Ok(Commissioned::Failed(status)) => {
                    return StackStopped::Commissioning(status);
                }
                Err(e) => return StackStopped::Error(e),
            }

            self.link_maintenance(&mut main_delay).await
        };

        drive(network, receive, persist).await
    }
}

/// What [`Stack::link_maintenance`] reacts to without waiting for the next
/// keepalive.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Trouble {
    /// A leave that does not ask this device back.
    Removed,
    /// A leave that does (3.6.1.10.4).
    RejoinRequested,
    /// Too many transmissions in a row went unanswered (3.6.3.7.1).
    ParentLinkFailed,
}

fn is_parent_link_failure(indication: &NlmeNwkStatusIndication) -> bool {
    indication.status == NetworkStatusCode::ParentLinkFailure
}

/// A configured extended PAN id of zero steers onto any network (BDB 8.2).
const ANY_EXTENDED_PAN_ID: u64 = 0;

/// Whether a remembered network satisfies the configured extended PAN id.
///
/// A configured wildcard accepts whatever network the device is on. Otherwise
/// the identifiers have to agree — including the case where the remembered
/// network carries no identifier at all, which cannot be shown to be the
/// configured one and so does not match.
const fn epid_matches(configured: u64, remembered: u64) -> bool {
    configured == ANY_EXTENDED_PAN_ID || configured == remembered
}

// polls `main` to completion while the background futures keep running
async fn drive<T>(
    main: impl Future<Output = T>,
    background: impl Future<Output = ()>,
    persist: impl Future<Output = ()>,
) -> T {
    let mut main = pin!(main);
    let mut background = pin!(background);
    let mut persist = pin!(persist);
    core::future::poll_fn(move |cx| {
        let _ = background.as_mut().poll(cx);
        let _ = persist.as_mut().poll(cx);
        Poll::Ready(ready!(main.as_mut().poll(cx)))
    })
    .await
}

impl<'d, M, H, S> Stack<'d, M, H, S>
where
    M: Mlme,
    H: ClusterRequestHandler,
    S: StorageDriver,
{
    /// The device this stack drives, for everything the application sends and
    /// asks itself (APSDE-SAP, binding, leaving).
    pub fn device(&self) -> &ZigbeeDevice<M> {
        &self.device
    }

    /// The configuration this stack runs with.
    pub fn config(&self) -> &StackConfig<'d> {
        &self.config
    }

    /// The BDB commissioning manager, for procedures the stack does not run
    /// itself — network formation, finding & binding, touchlink — and for the
    /// commissioning status (BDB 5.3.1).
    ///
    /// Commissioning procedures are not meant to overlap: do not start one
    /// while [`Self::run`] is commissioning.
    pub fn bdb(&self) -> &BaseDeviceBehavior {
        &self.bdb
    }

    /// Program the radio from the restored information base (3.6.8).
    ///
    /// A device reset while joined keeps its addresses but comes up with an
    /// unconfigured radio; this applies the PAN id, short address and channel
    /// so it can resume where it left off instead of re-commissioning.
    /// [`Self::run`] and [`Self::commission`] do this for you.
    pub async fn resume(&self) -> bool {
        let resuming = self.device.nlme().resume(self.config.channel()).await;
        if resuming {
            defmt_or_log::info!(
                "[APP] resuming on network: addr={:#06x}",
                nib::get_ref().network_address()
            );
        }
        resuming
    }

    /// Wait until the device is on the network with the network key
    /// installed, so the application can start talking to it.
    pub async fn wait_until_joined(&self) {
        self.device.wait_until_joined().await;
    }

    /// Persist everything before a reset the application knows is coming.
    ///
    /// Call this before a reboot, a deep sleep or a firmware update. The next
    /// boot then resumes anti-replay at the exact frame counters it had
    /// accepted; without it, counters come back quantized and a small window
    /// of already-seen counters is accepted again.
    pub async fn shutdown(&self) {
        self.storage.shutdown().await;
    }

    /// Forget the joined network and persist that, so the next boot
    /// re-commissions instead of resuming.
    pub async fn forget_network(&self) {
        self.device.forget_network();
        self.storage.flush().await;
    }

    /// Bring the device onto its network at startup.
    ///
    /// Runs the BDB initialization procedure first (7.1): a device that is
    /// still on a network rejoins it, keeping its keys. If that fails, the
    /// remembered network is forgotten and network steering commissions the
    /// device from scratch (BDB 8.2) — unless
    /// [`NetworkConfig::forget_on_failed_rejoin`] is off, which looks for the
    /// remembered network on every configured channel instead and otherwise
    /// returns [`Commissioned::Failed`] with the network kept.
    ///
    /// [`NetworkConfig::forget_on_failed_rejoin`]: crate::NetworkConfig::forget_on_failed_rejoin
    ///
    /// A remembered network whose extended PAN id is not the configured one is
    /// forgotten before the rejoin, so changing the configured network takes
    /// effect on the next boot rather than being masked by the persisted
    /// information base. [`Self::run`] does this for you; call it
    /// directly only when driving the stack's loops as separate tasks, and make
    /// sure [`Self::rx_loop`] is already running — it delivers the Trust
    /// Center's replies.
    pub async fn commission(&self, delay: &mut impl DelayNs) -> Result<Commissioned, NetworkError> {
        let on_a_network = self.resume().await;
        let device = &self.device;
        let config = &self.config;
        let bdb = &self.bdb;

        // the information base outlives a firmware update, so a device that
        // joined under an earlier configuration would keep rejoining that
        // network and silently ignore the new one
        let network = config.network();
        let configured_epid = network.extended_pan_id.0;
        let remembered_epid = *nib::get_ref().extended_panid();
        // a leave with the rejoin flag zeroes the remembered identifier
        // (3.6.1.10.1) without ending the membership, so a device that keeps
        // its network does not take a missing identifier for another network
        let left_to_rejoin =
            !network.forget_on_failed_rejoin && remembered_epid == ANY_EXTENDED_PAN_ID;
        if on_a_network && !left_to_rejoin && !epid_matches(configured_epid, remembered_epid) {
            defmt_or_log::warn!(
                "[APP] joined network epid={:#018x} is not the configured \
                 {:#018x}, forgetting it and commissioning again",
                remembered_epid,
                configured_epid
            );
            device.forget_network();
        }

        match bdb.start_initialization_procedure(device, delay).await? {
            Some(confirm) if confirm.status == NlmeJoinStatus::Success => {
                return Ok(Commissioned::Rejoined(confirm));
            }
            // the remembered parent is gone, but the network may be back on
            // another channel or router (3.6.1.4.2)
            Some(confirm) if !network.forget_on_failed_rejoin => {
                defmt_or_log::warn!(
                    "[APP] rejoin failed ({:?}), looking for the network",
                    confirm.status
                );
                let confirm = device
                    .rejoin(
                        network.extended_pan_id,
                        network.channels.clone(),
                        network.scan_duration,
                    )
                    .await?;
                return Ok(if confirm.status == NlmeJoinStatus::Success {
                    Commissioned::Rejoined(confirm)
                } else {
                    Commissioned::Failed(confirm.status)
                });
            }
            // on a network but unable to rejoin: the stale address and keys would
            // make NLME-JOIN refuse to re-associate, so drop them first
            Some(confirm) => {
                defmt_or_log::warn!(
                    "[APP] rejoin failed ({:?}), forgetting network",
                    confirm.status
                );
                device.forget_network();
            }
            // not on a network at all
            None => (),
        }

        let confirm = bdb
            .network_steering(
                device,
                delay,
                network.extended_pan_id,
                network.channels.clone(),
                network.scan_duration,
                config.device().capability_information,
            )
            .await?;

        if confirm.status == NlmeJoinStatus::Success {
            Ok(Commissioned::Steered(confirm))
        } else {
            Ok(Commissioned::Failed(confirm.status))
        }
    }

    /// Run the receive/dispatch loop forever.
    ///
    /// Waits for the join to complete before touching the radio, so it can be
    /// started ahead of commissioning. The receive strategy follows the joined
    /// capability (`nwkCapabilityInformation`, 3.4.1.3.1.1): a device with
    /// `rxOnWhenIdle = TRUE` listens for frames directly, while a sleepy end
    /// device polls its parent every `poll_interval_ms`. When the parent tracks
    /// data polls as keepalives, the polls also keep the device in its
    /// neighbor table and are sent at least as often as the negotiated
    /// keepalive interval (3.6.10.3).
    ///
    /// A leave takes the device off the network and parks the loop until it is
    /// back on. [`Self::run`] drives this for you.
    pub async fn rx_loop(&self, delay: &mut impl DelayNs) -> ! {
        let device = &self.device;
        let handler = &self.handler;
        let cfg = self.config.descriptors();
        // a restored network address means the device resumed on a network
        // without a fresh key exchange — release the gate immediately
        if nib::get_ref().network_address() != ShortAddress::default().0 {
            device.mark_rejoined();
        }
        device.wait_until_joined().await;

        if nib::get_ref()
            .capability_information()
            .receiver_on_when_idle()
        {
            defmt_or_log::trace!("[app]: start rx loop (rx on)");
            loop {
                // dispatching a leave closes the gate again, parking the loop
                // until the device has been rejoined or re-commissioned
                device.wait_until_joined().await;
                if let Err(e) = device.receive_and_dispatch(cfg, handler).await {
                    defmt_or_log::debug!("[APP] rx dispatch error: {:?}", e);
                }
            }
        }

        defmt_or_log::trace!("[app]: start rx loop (rx off, polling)");
        loop {
            device.wait_until_joined().await;
            match device.poll_and_dispatch(cfg, handler).await {
                // an acknowledged data poll shows the parent still holds this
                // device in its neighbor table (3.6.10.4)
                Ok(()) => {
                    if device.nlme().keepalive_method() == KeepaliveMethod::MacDataPoll {
                        device.nlme().refresh_parent_timeout();
                    }
                }
                Err(e) => defmt_or_log::debug!("[APP] rx dispatch error: {:?}", e),
            }
            // the time spent polling is not counted, so a frame is remembered
            // for slightly longer than its timeout, never shorter
            let interval = self.poll_interval_ms();
            delay.delay_ms(interval).await;
            device.age_duplicates(interval);
        }
    }

    /// Keep the parent link alive and rejoin whenever it is lost.
    ///
    /// Sends the periodic end-device keepalive (3.6.10.3) — for sleepy and
    /// `rxOnWhenIdle` devices alike — and reacts to everything that takes this
    /// device off the network: a failed keepalive, an expired local end-device
    /// timeout (3.6.10.6), a failed parent link reported while sending
    /// (3.6.3.7.1), and a leave asking the device to come back (3.6.1.10.4).
    /// Recovery is [`ZigbeeDevice::rejoin`], which keeps the keys.
    ///
    /// Returns only when the device is off the network for good: no rejoin got
    /// it back ([`StackStopped::Rejoin`]), or it was removed without being
    /// asked to rejoin ([`StackStopped::Left`]).
    /// [`Self::run`] drives this for you.
    pub async fn link_maintenance(&self, delay: &mut impl DelayNs) -> StackStopped {
        let device = &self.device;
        let config = &self.config;
        loop {
            let interval = device
                .nlme()
                .keepalive_interval_ms()
                .unwrap_or(config.timing().default_keepalive_interval_ms);
            // a negotiated interval can be over an hour, so trouble reported
            // meanwhile must not wait for its end
            let reported = with_timeout(self.trouble(), delay.delay_ms(interval)).await;

            // the error already covers a drained local end-device timeout
            let keepalive_failed = reported.is_none() && self.keepalive().await.is_err();
            // the keepalive may itself have fetched the leave
            if reported == Some(Trouble::Removed) || device.take_removed() {
                return StackStopped::Left;
            }
            let parent_link_failed = reported == Some(Trouble::ParentLinkFailed)
                || device
                    .nlme()
                    .take_nwk_status_indication()
                    .is_some_and(|indication| is_parent_link_failure(&indication));
            let rejoin_requested =
                reported == Some(Trouble::RejoinRequested) || device.take_rejoin_request();

            if !(keepalive_failed || parent_link_failed || rejoin_requested) {
                continue;
            }

            defmt_or_log::info!(
                "[APP] parent link lost (keepalive={}, status={}, leave={}), rejoining",
                keepalive_failed,
                parent_link_failed,
                rejoin_requested
            );
            let network = config.network();
            match device
                .rejoin(
                    network.extended_pan_id,
                    network.channels.clone(),
                    network.scan_duration,
                )
                .await
            {
                Ok(confirm) if confirm.status == NlmeJoinStatus::Success => (),
                Ok(confirm) => return StackStopped::Rejoin(confirm.status),
                Err(e) => return StackStopped::Error(e),
            }
        }
    }

    // waits for whatever takes this device off its network
    async fn trouble(&self) -> Trouble {
        let mut removed = pin!(self.device.wait_removed());
        let mut rejoin = pin!(self.device.wait_rejoin_request());
        let mut link = pin!(async {
            loop {
                let indication = self.device.nlme().wait_nwk_status_indication().await;
                if is_parent_link_failure(&indication) {
                    break;
                }
            }
        });
        core::future::poll_fn(|cx| {
            if removed.as_mut().poll(cx).is_ready() {
                Poll::Ready(Trouble::Removed)
            } else if rejoin.as_mut().poll(cx).is_ready() {
                Poll::Ready(Trouble::RejoinRequested)
            } else if link.as_mut().poll(cx).is_ready() {
                Poll::Ready(Trouble::ParentLinkFailed)
            } else {
                Poll::Pending
            }
        })
        .await
    }

    // one keepalive per keepalive interval (3.6.10.3); relies on a running
    // rx loop whose polls are the keepalives of a sleepy device. When no
    // keepalive method was negotiated, use MAC data polling as a fallback.
    async fn keepalive(&self) -> Result<(), NetworkError> {
        let device = &self.device;
        let handler = &self.handler;
        let nlme = device.nlme();
        let cfg = self.config.descriptors();
        let interval = nlme.keepalive_interval_ms().unwrap_or(0);
        let rx_on_when_idle = nib::get_ref()
            .capability_information()
            .receiver_on_when_idle();
        let result = match nlme.keepalive_method() {
            // every acknowledged rx loop poll restarts the local timeout, so
            // only age it here (3.6.10.6)
            KeepaliveMethod::MacDataPoll if !rx_on_when_idle => {
                if nlme.tick_parent_timeout(interval) {
                    return Err(NetworkError::ParentLinkFailure);
                }
                return Ok(());
            }
            // Use MAC polling when negotiated, or as a fallback when no
            // keepalive method was negotiated. Dispatch any retrieved frame.
            KeepaliveMethod::MacDataPoll | KeepaliveMethod::None => {
                let result = device.poll_and_dispatch(cfg, handler).await;
                if result.is_ok() {
                    nlme.refresh_parent_timeout();
                }
                result
            }
            KeepaliveMethod::TimeoutRequest => nlme.send_timeout_request_keepalive().await,
        };
        let Err(e) = result else {
            return Ok(());
        };

        // 3.6.10.6: an unanswered keepalive drains the local timeout, so a
        // single missed one does not yet count as a lost parent
        defmt_or_log::warn!("[APP] keepalive failed: {:?}", e);
        if nlme.tick_parent_timeout(interval) {
            return Err(NetworkError::ParentLinkFailure);
        }
        Err(e)
    }

    // 3.6.10.3: a poll that doubles as keepalive must not fall behind the
    // negotiated keepalive interval
    fn poll_interval_ms(&self) -> u32 {
        let configured = self.config.timing().poll_interval_ms;
        self.device
            .nlme()
            .negotiated_poll_interval_ms()
            .map_or(configured, |negotiated| configured.min(negotiated))
    }
}

#[cfg(test)]
mod tests {
    use core::cell::RefCell;
    use std::sync::Mutex;
    use std::sync::MutexGuard;
    use std::sync::Once;
    use std::vec::Vec;

    use zigbee_core::CurrentPowerMode;
    use zigbee_core::CurrentPowerSourceLevel;
    use zigbee_core::LogicalType;
    use zigbee_core::PowerSource;
    use zigbee_core::nwk::frame::CommandFrame as NwkCommandFrame;
    use zigbee_core::nwk::frame::DataFrame as NwkDataFrame;
    use zigbee_core::nwk::frame::Frame as NwkFrame;
    use zigbee_core::nwk::frame::command::Command;
    use zigbee_core::nwk::frame::command::leave::CommandOptions as LeaveCommandOptions;
    use zigbee_core::nwk::frame::command::leave::Leave;
    use zigbee_core::nwk::frame::frame_control::DiscoverRoute;
    use zigbee_core::nwk::frame::frame_control::FrameControl as NwkFrameControl;
    use zigbee_core::nwk::frame::frame_control::FrameType as NwkFrameType;
    use zigbee_core::nwk::frame::header::Header as NwkHeader;
    use zigbee_core::nwk::nib::CapabilityInformation;
    use zigbee_core::nwk::nib::DeviceType;
    use zigbee_core::nwk::nib::NetworkSecurityMaterialDescriptor;
    use zigbee_core::nwk::nib::NwkNeighbor;
    use zigbee_core::nwk::nib::relationship;
    use zigbee_core::security::SecurityContext;
    use zigbee_core::zdo::ClusterReply;
    use zigbee_core::zdo::ClusterRequest;
    use zigbee_core::zdo::config::DiscoveryType;
    use zigbee_core::zdo::descriptor::DeviceDescriptorConfig;
    use zigbee_core::zdo::descriptor::NodeDescriptorConfig;
    use zigbee_core::zdo::descriptor::PowerDescriptorConfig;
    use zigbee_mac::Address;
    use zigbee_mac::mlme::AssociationResponse;
    use zigbee_mac::mlme::MacConfig;
    use zigbee_mac::mlme::MacError;
    use zigbee_mac::mlme::ScanResult;
    use zigbee_mac::mlme::ScanType;
    use zigbee_types::ByteArray;
    use zigbee_types::IeeeAddress;
    use zigbee_types::StorageVec;

    use crate::config::DeviceConfig;
    use crate::config::NetworkConfig;
    use crate::config::TimingConfig;

    use super::*;

    const NETWORK: u64 = 0x00124b002a9a7166;

    // BDB 8.2: a wildcard takes whatever network the device is on
    #[test]
    fn a_wildcard_configuration_accepts_any_remembered_network() {
        assert!(epid_matches(ANY_EXTENDED_PAN_ID, NETWORK));
        assert!(epid_matches(ANY_EXTENDED_PAN_ID, ANY_EXTENDED_PAN_ID));
    }

    #[test]
    fn a_configured_network_accepts_only_itself() {
        assert!(epid_matches(NETWORK, NETWORK));
        assert!(!epid_matches(NETWORK, 0x00124b002a9a7167));
    }

    // a device joined before the identifier was recorded cannot be shown to be
    // on the configured network, so it is re-commissioned rather than resumed
    #[test]
    fn a_remembered_network_without_an_identifier_does_not_match() {
        assert!(!epid_matches(NETWORK, ANY_EXTENDED_PAN_ID));
    }

    const OUR_ADDRESS: u16 = 0x1234;

    // the information bases are process-wide singletons
    static INFORMATION_BASE: Mutex<()> = Mutex::new(());

    /// A radio nobody answers, recording the channels it was asked to scan.
    #[derive(Default)]
    struct SilentMac {
        scanned: RefCell<Vec<core::ops::Range<u8>>>,
        // the frame the parent holds for this device; with one, the parent is
        // there and acknowledges
        buffered: RefCell<Option<Vec<u8>>>,
        parent_acknowledges: bool,
    }

    impl Mlme for &SilentMac {
        fn ieee_address(&self) -> IeeeAddress {
            IeeeAddress(0xa4c1_0000_0000_0001)
        }

        async fn configure(&self, _config: MacConfig) {}

        async fn scan_network(
            &self,
            ty: ScanType,
            channels: core::ops::Range<u8>,
            _duration: u8,
        ) -> Result<ScanResult, MacError> {
            self.scanned.borrow_mut().push(channels);
            Ok(ScanResult {
                scan_type: ty,
                pan_descriptor: Default::default(),
            })
        }

        async fn associate(
            &self,
            _channel: u8,
            _dest: Address,
            _capabilities: zigbee_mac::CapabilityInformation,
        ) -> Result<AssociationResponse, MacError> {
            Err(MacError::NoAck)
        }

        async fn poll_data(
            &self,
            _coord_address: Address,
            buf: &mut [u8],
        ) -> Result<(usize, u8), MacError> {
            let frame = self.buffered.borrow_mut().take().ok_or(MacError::NoAck)?;
            buf[..frame.len()].copy_from_slice(&frame);
            Ok((frame.len(), 200))
        }

        async fn receive(&self, _buf: &mut [u8]) -> Result<(usize, u8), MacError> {
            core::future::pending().await
        }

        async fn transmit_data(&self, _dest: Address, _payload: &[u8]) -> Result<(), MacError> {
            if self.parent_acknowledges {
                Ok(())
            } else {
                Err(MacError::NoAck)
            }
        }

        fn random_u32(&self) -> u32 {
            0
        }
    }

    struct NoClusters;

    impl ClusterRequestHandler for NoClusters {
        fn handle(&self, _request: &ClusterRequest<'_>, _out: &mut [u8]) -> Option<ClusterReply> {
            None
        }
    }

    struct NoDelay;

    impl DelayNs for NoDelay {
        async fn delay_ns(&mut self, _ns: u32) {}
    }

    /// An end device holding the address and identifier of a joined network.
    fn joined_information_base(extended_pan_id: u64) -> MutexGuard<'static, ()> {
        static INIT: Once = Once::new();
        let guard = INFORMATION_BASE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        INIT.call_once(|| {
            nib::init();
            zigbee_core::aps::aib::init();
        });
        let nib = nib::get_ref();
        nib.update_network_address(|value| *value = OUR_ADDRESS);
        nib.update_extended_panid(|value| *value = extended_pan_id);
        guard
    }

    fn stack(
        mac: &SilentMac,
        forget_on_failed_rejoin: bool,
    ) -> Stack<'static, &SilentMac, NoClusters> {
        let config = StackConfig::new(
            NetworkConfig {
                extended_pan_id: IeeeAddress(NETWORK),
                channels: 11..27,
                scan_duration: 3,
                forget_on_failed_rejoin,
            },
            DeviceConfig {
                logical_type: LogicalType::EndDevice,
                capability_information: CapabilityInformation(0x80),
                discovery_type: DiscoveryType::default(),
                tc_link_key_exchange: true,
            },
            TimingConfig::default(),
            DeviceDescriptorConfig {
                node: NodeDescriptorConfig::default(),
                power: PowerDescriptorConfig {
                    current_power_mode: CurrentPowerMode::Synchronized,
                    available_power_sources: &[PowerSource::DisposableBattery],
                    current_power_source: PowerSource::DisposableBattery,
                    current_power_source_level: CurrentPowerSourceLevel::Full,
                },
                endpoints: &[],
            },
        );
        Stack::new(mac, config, NoClusters, NoStorage)
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
        match pin!(future).poll(&mut cx) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("the future is still waiting"),
        }
    }

    #[test]
    fn a_failed_rejoin_forgets_the_network_by_default() {
        let _guard = joined_information_base(NETWORK);
        let mac = SilentMac::default();

        let outcome = block_on(stack(&mac, true).commission(&mut NoDelay)).unwrap();

        assert!(matches!(outcome, Commissioned::Failed(_)));
        assert_eq!(nib::get_ref().network_address(), 0xffff);
    }

    #[test]
    fn a_failed_rejoin_can_keep_the_network_and_looks_on_every_channel() {
        let _guard = joined_information_base(NETWORK);
        let mac = SilentMac::default();

        let outcome = block_on(stack(&mac, false).commission(&mut NoDelay)).unwrap();

        assert!(matches!(outcome, Commissioned::Failed(_)));
        assert_eq!(nib::get_ref().network_address(), OUR_ADDRESS);
        assert_eq!(*nib::get_ref().extended_panid(), NETWORK);
        assert!(!mac.scanned.borrow().is_empty());
        assert!(mac.scanned.borrow().iter().all(|range| *range == (11..27)));
    }

    // 3.6.1.10.1: a leave with the rejoin flag zeroes the identifier only
    #[test]
    fn a_kept_network_survives_a_leave_that_zeroed_its_identifier() {
        let _guard = joined_information_base(ANY_EXTENDED_PAN_ID);
        let mac = SilentMac::default();

        block_on(stack(&mac, false).commission(&mut NoDelay)).unwrap();

        assert_eq!(nib::get_ref().network_address(), OUR_ADDRESS);
    }

    #[test]
    fn a_kept_network_still_gives_way_to_another_configured_one() {
        let _guard = joined_information_base(NETWORK + 1);
        let mac = SilentMac::default();

        block_on(stack(&mac, false).commission(&mut NoDelay)).unwrap();

        assert_eq!(nib::get_ref().network_address(), 0xffff);
    }

    /// Give the joined information base a network key and the coordinator as
    /// parent, and return the frame `payload` makes when that parent sends it.
    fn frame_from_parent(frame_type: NwkFrameType, payload: FromParent) -> Vec<u8> {
        let nib = nib::get_ref();
        let mut keys = StorageVec::new();
        keys.push(NetworkSecurityMaterialDescriptor {
            key_seq_number: 0,
            key: ByteArray([0x42; 16]),
            network_key_type: 0,
        })
        .unwrap();
        nib.update_security_material_set(|value| *value = keys);
        nib.update_incoming_frame_counters(|value| value.clear());
        let mut neighbors = StorageVec::new();
        neighbors
            .push(NwkNeighbor {
                extended_address: IeeeAddress(0),
                network_address: ShortAddress(0),
                device_type: DeviceType::Coordinator,
                rx_on_when_idle: true,
                end_device_configuration: 0,
                relationship: relationship::PARENT,
                lqi: 200,
                outgoing_cost: 0,
                age: 0,
                keepalive_received: false,
                extended_pan_id: IeeeAddress(NETWORK),
                logical_channel: 11,
                depth: 0,
                permit_joining: false,
                potential_parent: 1,
                router_capacity: true,
                end_device_capacity: true,
                update_id: 0,
                pan_id: 0xaaaa,
            })
            .unwrap();
        nib.update_neighbor_table(|value| *value = neighbors);

        let header = NwkHeader {
            frame_control: NwkFrameControl(0)
                .set_frame_type(frame_type)
                .set_protocol_version(2)
                .set_discover_route(DiscoverRoute::Suppress)
                .set_security_flag(true)
                .set_source_ieee_flag(true),
            destination: ShortAddress(OUR_ADDRESS),
            source: ShortAddress(0),
            radius: 1,
            sequence_number: 0,
            destination_ieee: None,
            source_ieee: Some(*nib.ieee_address()),
            multicast_control: None,
            source_route_subframe: None,
        };
        let frame = match payload {
            FromParent::Command(command) => {
                NwkFrame::NwkCommand(NwkCommandFrame { header, command })
            }
            FromParent::Data(payload) => NwkFrame::Data(NwkDataFrame { header, payload }),
        };
        let mut buf = std::vec![0u8; 128];
        let len = SecurityContext::get()
            .encrypt_nwk_frame_in_place(frame, &mut buf)
            .unwrap();
        buf.truncate(len);
        buf
    }

    enum FromParent {
        Command(Command<'static>),
        Data(&'static [u8]),
    }

    fn leave_request() -> Vec<u8> {
        frame_from_parent(
            NwkFrameType::NwkCommand,
            FromParent::Command(Command::Leave(Leave {
                command_options: LeaveCommandOptions(0).set_request(true),
            })),
        )
    }

    // an APS data frame carrying Mgmt_Leave_req (2.4.3.3.5) with these options
    fn mgmt_leave_request(asdu: &'static [u8; 18]) -> Vec<u8> {
        frame_from_parent(NwkFrameType::Data, FromParent::Data(asdu))
    }

    #[test]
    fn a_leave_request_from_the_parent_stops_the_stack() {
        let _guard = joined_information_base(NETWORK);
        let mac = SilentMac {
            parent_acknowledges: true,
            ..SilentMac::default()
        };
        let stack = stack(&mac, false);
        *mac.buffered.borrow_mut() = Some(leave_request());

        let stopped = block_on(stack.link_maintenance(&mut NoDelay));

        assert!(matches!(stopped, StackStopped::Left));
        assert_eq!(nib::get_ref().network_address(), 0xffff);
    }

    #[test]
    fn a_management_leave_request_stops_the_stack() {
        let _guard = joined_information_base(NETWORK);
        let mac = SilentMac {
            parent_acknowledges: true,
            ..SilentMac::default()
        };
        let stack = stack(&mac, false);
        *mac.buffered.borrow_mut() = Some(mgmt_leave_request(&[
            0x00, 0x00, 0x34, 0x00, 0x00, 0x00, 0x00, 0x01, // APS header, endpoint 0
            0x09, 0, 0, 0, 0, 0, 0, 0, 0, 0x00, // sequence, this device, no rejoin
        ]));

        let stopped = block_on(stack.link_maintenance(&mut NoDelay));

        assert!(matches!(stopped, StackStopped::Left));
        assert_eq!(nib::get_ref().network_address(), 0xffff);
    }

    #[test]
    fn a_management_leave_with_rejoin_tries_to_get_back() {
        let _guard = joined_information_base(NETWORK);
        let mac = SilentMac {
            parent_acknowledges: true,
            ..SilentMac::default()
        };
        let stack = stack(&mac, false);
        *mac.buffered.borrow_mut() = Some(mgmt_leave_request(&[
            0x00, 0x00, 0x34, 0x00, 0x00, 0x00, 0x00, 0x01, // APS header, endpoint 0
            0x09, 0, 0, 0, 0, 0, 0, 0, 0, 0x80, // sequence, this device, rejoin
        ]));

        let stopped = block_on(stack.link_maintenance(&mut NoDelay));

        // nobody answers the rejoin here; what counts is that it was tried and
        // that the network is still known
        assert!(matches!(stopped, StackStopped::Rejoin(_)));
        assert_eq!(nib::get_ref().network_address(), OUR_ADDRESS);
    }

    /// A keepalive interval that has not passed yet.
    struct LongDelay;

    impl DelayNs for LongDelay {
        async fn delay_ns(&mut self, _ns: u32) {
            core::future::pending().await
        }
    }

    #[test]
    fn a_lost_parent_is_not_left_for_the_next_keepalive() {
        let _guard = joined_information_base(NETWORK);
        let mac = SilentMac::default();
        let stack = stack(&mac, false);
        let _ = leave_request(); // for its keys and its parent

        // 3.6.3.7: three transmissions in a row that nobody acknowledged
        for _ in 0..3 {
            assert!(block_on(stack.device().announce_self()).is_err());
        }
        let stopped = block_on(stack.link_maintenance(&mut LongDelay));

        assert!(matches!(stopped, StackStopped::Rejoin(_)));
        assert!(!mac.scanned.borrow().is_empty());
    }

    #[test]
    fn a_healthy_link_waits_for_the_next_keepalive() {
        let _guard = joined_information_base(NETWORK);
        let mac = SilentMac::default();
        let stack = stack(&mac, false);
        let _ = leave_request();
        assert!(block_on(stack.device().announce_self()).is_err());

        let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
        let mut delay = LongDelay;
        let mut maintenance = pin!(stack.link_maintenance(&mut delay));

        assert!(maintenance.as_mut().poll(&mut cx).is_pending());
        assert!(mac.scanned.borrow().is_empty());
    }
}
