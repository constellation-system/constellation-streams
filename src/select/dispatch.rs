// Copyright © 2024-26 The Johns Hopkins Applied Physics Laboratory LLC.
//
// This program is free software: you can redistribute it and/or
// modify it under the terms of the GNU Affero General Public License,
// version 3, as published by the Free Software Foundation.  If you
// would like to purchase a commercial license for this software, please
// contact APL’s Tech Transfer at 240-592-0817 or
// techtransfer@jhuapl.edu.
//
// This program is distributed in the hope that it will be useful, but
// WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
// Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public
// License along with this program.  If not, see
// <https://www.gnu.org/licenses/>.

//! Adaptive ranking and selection from a set of streams, for
//! dispatched sessions.
//!
//! This module provides [`DispatchSelector`], which is a more limited
//! implementation of the functionality provided by
//! [`StreamSelector`](crate::select::StreamSelector), suitable for
//! dispatched sessions.  [`DispatchSelector`] keeps a collection of
//! streams and manages a scheduler for selecting among them; however,
//! it does not have a [`Channels`](crate::channels::Channels)
//! instance for obtaining a set of possible streams.  Streams are
//! provided exclusively through its [`StreamReporter`] instance.

use std::collections::HashMap;
use std::convert::Infallible;
use std::fmt::Debug;
use std::fmt::Display;
use std::fmt::Error;
use std::fmt::Formatter;
use std::hash::Hash;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::RwLock;
use std::time::Instant;

use constellation_common::config::Create;
use constellation_common::config::CreateWithParam;
use constellation_common::error::ErrorScope;
use constellation_common::error::MutexPoison;
use constellation_common::error::RecoverableError;
use constellation_common::error::ScopedError;
use constellation_common::error::WithMutexPoison;
use constellation_common::hashid::HashID;
use constellation_common::retry::Retry;
use constellation_common::retry::RetryIndefResult;
use constellation_common::retry::RetryResult;
use constellation_common::retry::next_retry;
use constellation_common::sched::DenseItemID;
use constellation_common::sched::EpochChange;
use constellation_common::sched::PassthruPolicy;
use constellation_common::sched::RefreshError;
use constellation_common::sched::ReportError;
use constellation_common::sched::Scheduler;
use constellation_common::sched::SelectError;
use constellation_common::util::LazyInitVec;
use log::debug;
use log::error;
use log::trace;

use crate::channels::ChannelsShutdown;
use crate::config::DispatchConfig;
use crate::config::FarSchedulerConfig;
use crate::error::ErrorReportInfo;
use crate::large_obj::LargeObjID;
use crate::select::PartiesBatchError;
use crate::select::SelectionsError;
use crate::select::SelectorAbortRetry;
use crate::select::SelectorBatchError;
use crate::select::SelectorBatchSelectError;
use crate::select::SelectorReportFailureError;
use crate::select::SelectorSelections;
use crate::select::SelectorStartRetry;
use crate::select::SelectorStreamError;
use crate::select::StreamSelectorBatch;
use crate::select::StreamSelectorReportError;
use crate::select::StreamsIdx;
use crate::select::sched::FarHistory;
use crate::select::sched::FarHistoryConfig;
use crate::stream::LargeObjOfferStream;
use crate::stream::LargeObjStream;
use crate::stream::NullPullStreams;
use crate::stream::Parties;
use crate::stream::PullStreamsOutput;
use crate::stream::PushStream;
use crate::stream::PushStreamAdd;
use crate::stream::PushStreamPartyID;
use crate::stream::PushStreamPrivate;
use crate::stream::PushStreamPrivateSingle;
use crate::stream::PushStreamReportBatchError;
use crate::stream::PushStreamReportError;
use crate::stream::PushStreamShared;
use crate::stream::PushStreamSharedSingle;
use crate::stream::StreamID;
use crate::stream::StreamRefresh;
use crate::stream::StreamReporter;
use crate::stream::StreamRetry;
use crate::stream::StreamShutdown;

/// [`PushStreamPrivate`] instance for selecting among different
/// streams for a given party.
///
/// This type provides adaptive stream selection and scheduling
/// capabilities similar to
/// [`StreamSelector`](crate::select::StreamSelector); however, it
/// does not maintain a [`Channels`](crate::channels::Channels)
/// instance for obtaining candidate streams; rather, it selects from
/// among streams that have been provided by its [`StreamReporter`]
/// instance.
///
/// This is typically used as a stream implementation for sessions
/// that are dynamically dispatched in response to a thread using
/// [`listen`](crate::channels::ChannelsListen::listen) to obtain
/// incoming sessions.
///
/// # Type Parameters
///
/// - `Epochs`: Type of epoch ID generators.
///
/// - `StreamID`: Type of IDs for underlying streams.
///
/// - `Stream`: Type of underlying streams.
///
/// - `Ctx`: Type of contexts.
pub struct DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Default,
    StreamID: Clone + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx> {
    /// Mutable state.
    state: Arc<RwLock<DispatchSelectorState<Epochs, StreamID, Stream, Ctx>>>,
    /// When to next refresh the set of possible streams.
    refresh_when: Arc<RwLock<Option<Instant>>>
}

struct DispatchSelectorState<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Iterator,
    StreamID: Clone + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx> {
    ctx: PhantomData<Ctx>,
    /// Scheduler to use for selecting a raw stream.
    sched: Scheduler<Epochs, FarHistory, PassthruPolicy<StreamID>, ()>,
    /// A mapping from the endpoint address, channel, and parameter
    /// set to dense IDs for this epoch.
    ///
    /// This is regenerated at the start of each epoch.
    stream_ids: HashMap<StreamID, StreamsIdx>,
    /// The current set of possible streams, and any active stream objects.
    ///
    /// This is regenerated at the start of each epoch.
    streams: Vec<StreamEntry<StreamID, Stream>>
}

/// Entry in the streams array, representing a possible stream.
struct StreamEntry<StreamID, Stream> {
    /// Identifier of the stream.
    id: StreamID,
    /// Stream, if it has been created.
    stream: Stream
}

/// Errors that can occur when creating a [`DispatchSelector`].
#[derive(Debug)]
pub enum DispatchSelectorCreateError<Epochs> {
    /// Error occurred during the initial refresh.
    Refresh {
        /// The error that occurred during the initial refresh.
        err: RefreshError
    },
    /// Error occurred creating the `Epochs` instance.
    Epochs {
        /// The error that occurred creating the `Epochs` instance.
        err: Epochs
    }
}

/// Errors that can occur when selecting a stream on a [`DispatchSelector`].
#[derive(Debug)]
pub enum DispatchSelectorSelectError<Item> {
    /// Error occurred while selecting the stream.
    Select {
        /// Error while selecting the stream.
        err: SelectError
    },
    /// Error occurred while reporting failure.
    Report {
        /// Error while reporting failure.
        err: ReportError<Item>
    },
    /// Mutex poisoned.
    MutexPoison
}

/// Errors that can occur when reporting a success or failure.
#[derive(Debug)]
pub enum DispatchSelectorReportError<Report, StreamID> {
    /// Error occurred reporting the stream.
    Report {
        /// The error that occurred reporting the stream.
        err: Report
    },
    /// Error occurred refreshing the scheduler.
    Refresh {
        /// The error that occurred refreshing the scheduler.
        err: DispatchSelectorRefreshError<StreamID>
    },
    /// Mutex poisoned.
    MutexPoison
}

/// Errors that can occur refreshing a scheduler.
#[derive(Debug)]
pub enum DispatchSelectorRefreshError<StreamID> {
    /// Error occurred refreshing the scheduler.
    Refresh {
        /// The error that occurred refreshing the scheduler.
        err: RefreshError
    },
    /// Index assignment skipped an index.
    BadID {
        /// The stream ID.
        id: StreamID
    }
}

impl<StreamID> ScopedError for DispatchSelectorRefreshError<StreamID> {
    fn scope(&self) -> ErrorScope {
        match self {
            DispatchSelectorRefreshError::Refresh { err } => err.scope(),
            DispatchSelectorRefreshError::BadID { .. } => {
                ErrorScope::Unrecoverable
            }
        }
    }
}

impl<Report, StreamID> ScopedError
    for DispatchSelectorReportError<Report, StreamID>
where
    Report: ScopedError
{
    fn scope(&self) -> ErrorScope {
        match self {
            DispatchSelectorReportError::Report { err } => err.scope(),
            DispatchSelectorReportError::Refresh { err } => err.scope(),
            DispatchSelectorReportError::MutexPoison => {
                ErrorScope::Unrecoverable
            }
        }
    }
}

impl<Epochs> ScopedError for DispatchSelectorCreateError<Epochs>
where
    Epochs: ScopedError
{
    fn scope(&self) -> ErrorScope {
        match self {
            DispatchSelectorCreateError::Refresh { err } => err.scope(),
            DispatchSelectorCreateError::Epochs { err } => err.scope()
        }
    }
}

impl<Item> ScopedError for DispatchSelectorSelectError<Item> {
    fn scope(&self) -> ErrorScope {
        match self {
            DispatchSelectorSelectError::Select { err } => err.scope(),
            DispatchSelectorSelectError::Report { err } => err.scope(),
            DispatchSelectorSelectError::MutexPoison => {
                ErrorScope::Unrecoverable
            }
        }
    }
}

impl<Item> RecoverableError for DispatchSelectorSelectError<Item>
where
    Item: Debug + Display
{
    type Completable = Infallible;
    type Permanent = Self;

    fn split(self) -> (Option<Self::Completable>, Option<Self::Permanent>) {
        (None, Some(self))
    }
}

impl<Epochs, StreamID, Stream, Ctx>
    DispatchSelectorState<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Iterator,
    Epochs::Item: Clone + Display + Eq,
    StreamID: Clone + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx>
{
    fn create(
        config: FarSchedulerConfig,
        retry: Retry,
        epochs: Epochs
    ) -> Result<Self, RefreshError> {
        let config = FarHistoryConfig::from(&config);
        let sched =
            Scheduler::new(config, retry, PassthruPolicy::default(), epochs)?;

        Ok(DispatchSelectorState {
            ctx: PhantomData,
            sched: sched,
            stream_ids: HashMap::new(),
            streams: Vec::new()
        })
    }

    fn with_capacity(
        config: FarSchedulerConfig,
        retry: Retry,
        epochs: Epochs,
        size: usize
    ) -> Result<Self, RefreshError> {
        let config = FarHistoryConfig::from(&config);
        let sched =
            Scheduler::new(config, retry, PassthruPolicy::default(), epochs)?;

        Ok(DispatchSelectorState {
            ctx: PhantomData,
            sched: sched,
            stream_ids: HashMap::with_capacity(size),
            streams: Vec::new()
        })
    }

    #[inline]
    fn epoch(&self) -> Epochs::Item {
        self.sched.epoch().clone()
    }

    #[inline]
    fn take(self) -> Vec<(StreamID, Stream)> {
        self.streams
            .into_iter()
            .map(|ent| (ent.id, ent.stream))
            .collect()
    }

    fn add_stream(
        &mut self,
        stream_id: StreamID,
        stream: Stream
    ) -> Result<(), DispatchSelectorRefreshError<StreamID>> {
        trace!(target: "dispatch-selector-state",
               "adding stream {}",
               stream_id);

        self.streams.push(StreamEntry {
            id: stream_id,
            stream: stream
        });

        let ids = self.streams.iter().map(|entry| (entry.id.clone(), ()));
        let now = Instant::now();

        // Update the scheduler, possibly get a new epoch
        if let Some(epoch) = self
            .sched
            .refresh(now, ids)
            .map_err(|err| DispatchSelectorRefreshError::Refresh { err: err })?
        {
            self.epoch_change(epoch)?;
        }

        Ok(())
    }

    fn epoch_change(
        &mut self,
        epoch: EpochChange<Epochs::Item, StreamID, ()>
    ) -> Result<(), DispatchSelectorRefreshError<StreamID>> {
        debug!(target: "dispatch-selector-state",
               "changing epoch");

        let (_, dense_ids, _, _) = epoch.take();
        let mut old_streams: HashMap<StreamID, Stream> = self
            .streams
            .drain(..)
            .map(|StreamEntry { id, stream }| (id, stream))
            .collect();
        let mut new_streams = Vec::with_capacity(dense_ids.len());
        let mut new_stream_ids = HashMap::with_capacity(dense_ids.len());

        for (i, (id, ())) in dense_ids.into_iter().enumerate() {
            trace!(target: "dispatch-selector-state",
                   "assigning {} index {}",
                   id, i);

            let stream = old_streams.remove(&id).ok_or(
                DispatchSelectorRefreshError::BadID { id: id.clone() }
            )?;

            new_streams.push(StreamEntry {
                stream: stream,
                id: id.clone()
            });
            new_stream_ids.insert(id, StreamsIdx::from(i));
        }

        self.streams = new_streams;
        self.stream_ids = new_stream_ids;

        // XXX need to shut down all the remaining old streams

        Ok(())
    }

    /// Report a success for a given stream.
    fn success(
        &mut self,
        stream_id: StreamID
    ) -> Result<(), StreamSelectorReportError<ReportError<StreamID>>> {
        trace!(target: "dispatch-selector-state",
               "recording success for {}",
               stream_id);

        let idx = self
            .stream_ids
            .get(&stream_id)
            .ok_or(StreamSelectorReportError::NotFound)?;
        let id = DenseItemID::new(self.sched.epoch().clone(), idx.0);

        self.success_id(&id)
            .map_err(|err| StreamSelectorReportError::Report { err: err })
    }

    /// Report a success for the stream identified by `id`.
    #[inline]
    fn success_id(
        &mut self,
        id: &DenseItemID<Epochs::Item>
    ) -> Result<(), ReportError<StreamID>> {
        self.sched.success_id(id)
    }

    // XXX Need to clear out streams that have failed with an error
    // indicating the stream is no longer viable.

    /// Report a success for a given stream.
    fn failure(
        &mut self,
        stream_id: StreamID
    ) -> Result<(), StreamSelectorReportError<ReportError<StreamID>>> {
        trace!(target: "dispatch-selector-state",
               "recording failure for {}",
               stream_id);

        let idx = self
            .stream_ids
            .get(&stream_id)
            .ok_or(StreamSelectorReportError::NotFound)?;
        let id = DenseItemID::new(self.sched.epoch().clone(), idx.0);

        self.failure_id(&id)
            .map_err(|err| StreamSelectorReportError::Report { err: err })
    }

    /// Report a failure for the stream identified by `id`.
    #[inline]
    pub fn failure_id(
        &mut self,
        id: &DenseItemID<Epochs::Item>
    ) -> Result<(), ReportError<StreamID>> {
        self.sched.failure_id(id)
    }

    fn do_select(
        &mut self
    ) -> Result<
        RetryIndefResult<(Stream, DenseItemID<Epochs::Item>)>,
        DispatchSelectorSelectError<StreamID>
    > {
        Ok(self
            .sched
            .select()
            .map_err(|err| DispatchSelectorSelectError::Select { err: err })?
            .flat_map(|(_, _, dense_id)| {
                let StreamEntry { stream, .. } = &self.streams[dense_id.idx()];

                RetryIndefResult::Success((stream.clone(), dense_id))
            }))
    }

    fn batch_stream(
        &self,
        batch: &StreamSelectorBatch<
            Epochs::Item,
            <Stream as PushStream<Ctx>>::BatchID
        >
    ) -> Result<Stream, SelectorStreamError<Epochs::Item>> {
        // Check that the epochs match.
        let curr_epoch = self.epoch();

        if batch.stream.epoch() == &curr_epoch {
            Ok(self.streams[batch.stream.idx()].stream.clone())
        } else {
            Err(SelectorStreamError::EpochMismatch {
                curr: curr_epoch,
                batch: batch.stream.epoch().clone()
            })
        }
    }

    fn dense_id_stream(
        &self,
        id: &DenseItemID<Epochs::Item>
    ) -> Result<Stream, SelectorStreamError<Epochs::Item>> {
        // Check that the epochs match.
        let curr_epoch = self.epoch();

        if id.epoch() == &curr_epoch {
            Ok(self.streams[id.idx()].stream.clone())
        } else {
            Err(SelectorStreamError::EpochMismatch {
                curr: curr_epoch,
                batch: id.epoch().clone()
            })
        }
    }

    fn cancel_batches(&mut self) {
        for stream in self
            .streams
            .iter_mut()
            .map(|StreamEntry { stream, .. }| stream)
        {
            stream.cancel_batches()
        }
    }
}

impl<Epochs, StreamID, Stream, Ctx> Clone
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Default,
    StreamID: Clone + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx>
{
    fn clone(&self) -> Self {
        DispatchSelector {
            refresh_when: self.refresh_when.clone(),
            state: self.state.clone()
        }
    }
}

impl<Epochs, StreamID, Stream, Party, Ctx>
    StreamReporter<Party, StreamID, Stream>
    for DispatchSelectorState<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Item: Clone + Default + Debug + Display + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx>
{
    type ReportStreamError = DispatchSelectorRefreshError<StreamID>;

    fn report_stream(
        &mut self,
        _party: &Party,
        stream_id: StreamID,
        stream: Stream
    ) -> Result<Option<Stream>, Self::ReportStreamError> {
        debug!(target: "dispatch-selector",
               "reporting stream for {}",
               stream_id);

        match self.stream_ids.get(&stream_id) {
            Some(idx) => {
                let idx: usize = idx.into();

                trace!(target: "dispatch-selector",
                       "stream {} already existed",
                       stream_id);

                Ok(Some(self.streams[idx].stream.clone()))
            }
            None => {
                trace!(target: "dispatch-selector",
                       "adding stream {}",
                       stream_id);

                self.add_stream(stream_id, stream)?;

                Ok(None)
            }
        }
    }
}

impl<Epochs, Stream, Ctx, Chans, InnerCtx>
    StreamShutdown<
        Chans,
        StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>,
        InnerCtx
    >
    for DispatchSelector<
        Epochs,
        StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>,
        Stream,
        Ctx
    >
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Default + Debug + Display + Eq,
    Stream: Clone + PushStream<Ctx>,
    Chans: ChannelsShutdown<InnerCtx, Stream = Stream>
{
    fn shutdown_stream(
        self,
        ctx: &mut InnerCtx,
        chans: &mut Chans
    ) -> Result<
        RetryResult<
            (Option<Vec<Chans::Param>>, Option<Instant>),
            Vec<
                StreamRetry<
                    StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>,
                    Chans::StreamShutdownRetry
                >
            >
        >,
        Chans::StreamShutdownError
    > {
        debug!(target: "stream-selector",
               "shutting down stream selector");

        if let Some(state) = Arc::into_inner(self.state) {
            match state.into_inner() {
                Ok(state) => {
                    let mut res = None;
                    let mut when = None;
                    let nstreams = state.streams.len();
                    let mut retries = LazyInitVec::new(nstreams);

                    for party in state.streams.into_iter() {
                        trace!(target: "stream-selector",
                               "shutting down stream {}",
                               party.id);

                        match chans.shutdown_stream(
                            ctx,
                            party.id.channel(),
                            party.id.param(),
                            party.stream
                        )? {
                            RetryResult::Success((params, retry)) => {
                                res = params.or(res);
                                when = next_retry(&retry, &when);
                            }
                            RetryResult::Retry(retry) => {
                                let retry = StreamRetry::new(party.id, retry);

                                retries.push(retry);
                            }
                        }
                    }

                    if let Some(retries) = retries.take() {
                        Ok(RetryResult::Retry(retries))
                    } else {
                        Ok(RetryResult::Success((res, when)))
                    }
                }
                Err(err) => {
                    error!(target: "stream-selector",
                           "could not unbox RwLock: {}",
                           err);

                    Ok(RetryResult::Success((None, None)))
                }
            }
        } else {
            error!(target: "stream-selector",
                   "could not unbox Arc");

            Ok(RetryResult::Success((None, None)))
        }
    }
}

impl<Epochs, StreamID, Stream, Party, Ctx>
    StreamReporter<Party, StreamID, Stream>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Default + Debug + Display + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx>
{
    type ReportStreamError =
        WithMutexPoison<DispatchSelectorRefreshError<StreamID>>;

    fn report_stream(
        &mut self,
        party: &Party,
        stream_id: StreamID,
        stream: Stream
    ) -> Result<Option<Stream>, Self::ReportStreamError> {
        self.state
            .write()
            .map_err(|_| WithMutexPoison::MutexPoison)?
            .report_stream(party, stream_id, stream)
            .map_err(|err| WithMutexPoison::Inner { err: err })
    }
}

impl<'a, Epochs, StreamID, Stream, Ctx> CreateWithParam<&'a mut Ctx>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Default + Display + Eq,
    StreamID: Clone + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx>
{
    type Config = DispatchConfig<Epochs::Config>;
    type CreateError = DispatchSelectorCreateError<Epochs::CreateError>;

    fn create(
        config: DispatchConfig<Epochs::Config>,
        _ctx: &'a mut Ctx
    ) -> Result<Self, DispatchSelectorCreateError<Epochs::CreateError>> {
        let (scheduler, epochs, retry, size_hint) = config.take();
        let epochs = Epochs::create(epochs)
            .map_err(|err| DispatchSelectorCreateError::Epochs { err: err })?;
        let state = match size_hint {
            Some(size) => DispatchSelectorState::with_capacity(
                scheduler, retry, epochs, size
            ),
            None => DispatchSelectorState::create(scheduler, retry, epochs)
        }
        .map_err(|err| DispatchSelectorCreateError::Refresh { err: err })?;
        let now = Instant::now();

        Ok(DispatchSelector {
            state: Arc::new(RwLock::new(state)),
            refresh_when: Arc::new(RwLock::new(Some(now)))
        })
    }
}

impl<Epochs, StreamID, Stream, Ctx>
    DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Default + Display + Eq,
    StreamID: Clone + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx>
{
    /// Report a success for a given stream.
    #[inline]
    pub fn success(
        &mut self,
        stream_id: StreamID
    ) -> Result<(), StreamSelectorReportError<ReportError<StreamID>>> {
        match self.state.write() {
            Ok(mut guard) => guard.success(stream_id),
            Err(_) => Err(StreamSelectorReportError::MutexPoison)
        }
    }

    /// Report a success for the stream identified by `id`.
    #[inline]
    pub fn success_id(
        &mut self,
        id: &DenseItemID<Epochs::Item>
    ) -> Result<(), StreamSelectorReportError<ReportError<StreamID>>> {
        match self.state.write() {
            Ok(mut guard) => guard
                .success_id(id)
                .map_err(|err| StreamSelectorReportError::Report { err: err }),
            Err(_) => Err(StreamSelectorReportError::MutexPoison)
        }
    }

    /// Report a success for a given stream.
    #[inline]
    pub fn failure(
        &mut self,
        stream_id: StreamID
    ) -> Result<(), StreamSelectorReportError<ReportError<StreamID>>> {
        match self.state.write() {
            Ok(mut guard) => guard.failure(stream_id),
            Err(_) => Err(StreamSelectorReportError::MutexPoison)
        }
    }

    /// Report a failure for the stream identified by `id`.
    #[inline]
    pub fn failure_id(
        &mut self,
        id: &DenseItemID<Epochs::Item>
    ) -> Result<(), StreamSelectorReportError<ReportError<StreamID>>> {
        match self.state.write() {
            Ok(mut guard) => guard
                .failure_id(id)
                .map_err(|err| StreamSelectorReportError::Report { err: err }),
            Err(_) => Err(StreamSelectorReportError::MutexPoison)
        }
    }

    /// Select a stream from among the set of possible streams.
    ///
    /// This will first refresh the set of possible streams as per
    /// [`refresh`](crate::select::StreamSelector::refresh).  Then,
    /// the scheduler will be used to select from among the possible
    /// streams.  Both the stream and its dense index will be
    /// returned.
    pub fn select_stream(
        &mut self
    ) -> Result<
        RetryIndefResult<(Stream, DenseItemID<Epochs::Item>)>,
        DispatchSelectorSelectError<StreamID>
    > {
        // First try to refresh, if needed.
        match self.state.write() {
            Ok(mut guard) => guard.do_select(),
            Err(_) => Err(DispatchSelectorSelectError::MutexPoison)
        }
    }

    fn batch_stream(
        &self,
        batch: &StreamSelectorBatch<
            Epochs::Item,
            <Stream as PushStream<Ctx>>::BatchID
        >
    ) -> Result<Stream, SelectorStreamError<Epochs::Item>> {
        match self.state.read() {
            Ok(guard) => guard.batch_stream(batch),
            Err(_) => Err(SelectorStreamError::MutexPoison)
        }
    }

    fn dense_id_stream(
        &self,
        id: &DenseItemID<Epochs::Item>
    ) -> Result<Stream, SelectorStreamError<Epochs::Item>> {
        match self.state.read() {
            Ok(guard) => guard.dense_id_stream(id),
            Err(_) => Err(SelectorStreamError::MutexPoison)
        }
    }

    /// Destroy this `DispatchSelector` and obtain its underlying streams.
    ///
    /// This is typically used for shutting down a stream, so that the
    /// underlying streams can also be shut down.
    ///
    /// # Return Value
    ///
    /// An array of `(id, stream)` pairs for all the underlying streams.
    #[inline]
    pub fn take(self) -> Result<Vec<(StreamID, Stream)>, MutexPoison> {
        Ok(Arc::into_inner(self.state)
            .ok_or(MutexPoison)?
            .into_inner()
            .map_err(|_| MutexPoison)?
            .take())
    }
}

// XXX Eliminate code duplication here

impl<Epochs, StreamID, Stream, Ctx> PushStream<Ctx>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx>
{
    type BatchID =
        StreamSelectorBatch<Epochs::Item, <Stream as PushStream<Ctx>>::BatchID>;
    type CancelBatchError = SelectorBatchError<
        Epochs::Item,
        <Stream as PushStream<Ctx>>::CancelBatchError
    >;
    type CancelBatchRetry = <Stream as PushStream<Ctx>>::CancelBatchRetry;
    type FinishBatchError = SelectorBatchError<
        Epochs::Item,
        <Stream as PushStream<Ctx>>::FinishBatchError
    >;
    type FinishBatchRetry = <Stream as PushStream<Ctx>>::FinishBatchRetry;
    type ReportError = SelectorReportFailureError<
        Epochs::Item,
        StreamID,
        <Stream as PushStream<Ctx>>::ReportError
    >;
    type StreamFlags = <Stream as PushStream<Ctx>>::StreamFlags;

    #[inline]
    fn empty_flags_with_capacity(size: usize) -> Self::StreamFlags {
        Stream::empty_flags_with_capacity(size)
    }

    fn finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>
    {
        self.batch_stream(batch)
            .map_err(|err| SelectorBatchError::Stream { err: err })?
            .finish_batch(ctx, flags, &batch.batch_id)
            .map_err(|err| SelectorBatchError::Batch { batch: err })
    }

    fn retry_finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        retry: Self::FinishBatchRetry
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>
    {
        self.batch_stream(batch)
            .map_err(|err| SelectorBatchError::Stream { err: err })?
            .retry_finish_batch(ctx, flags, &batch.batch_id, retry)
            .map_err(|err| SelectorBatchError::Batch { batch: err })
    }

    fn complete_finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        err: <Self::FinishBatchError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>
    {
        self.batch_stream(batch)
            .map_err(|err| SelectorBatchError::Stream { err: err })?
            .complete_finish_batch(ctx, flags, &batch.batch_id, err)
            .map_err(|err| SelectorBatchError::Batch { batch: err })
    }

    fn cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>
    {
        self.batch_stream(batch)
            .map_err(|err| SelectorBatchError::Stream { err: err })?
            .cancel_batch(ctx, flags, &batch.batch_id)
            .map_err(|err| SelectorBatchError::Batch { batch: err })
    }

    fn retry_cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        retry: Self::CancelBatchRetry
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>
    {
        self.batch_stream(batch)
            .map_err(|err| SelectorBatchError::Stream { err: err })?
            .retry_cancel_batch(ctx, flags, &batch.batch_id, retry)
            .map_err(|err| SelectorBatchError::Batch { batch: err })
    }

    fn complete_cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        err: <Self::CancelBatchError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>
    {
        self.batch_stream(batch)
            .map_err(|err| SelectorBatchError::Stream { err: err })?
            .complete_cancel_batch(ctx, flags, &batch.batch_id, err)
            .map_err(|err| SelectorBatchError::Batch { batch: err })
    }

    #[inline]
    fn cancel_batches(&mut self) {
        match self.state.write() {
            Ok(mut guard) => guard.cancel_batches(),
            Err(_) => {
                error!(target: "dispatch-selector",
                       "mutex poisoned in cancel_batches")
            }
        }
    }

    fn report_failure(
        &mut self,
        batch: &Self::BatchID
    ) -> Result<(), Self::ReportError> {
        self.failure_id(&batch.stream)
            .map_err(|err| SelectorReportFailureError::Report { err: err })?;

        self.batch_stream(batch)
            .map_err(|err| SelectorReportFailureError::Stream { err: err })?
            .report_failure(&batch.batch_id)
            .map_err(|err| SelectorReportFailureError::Inner { err: err })
    }
}

impl<Epochs, StreamID, Stream, Ctx>
    PushStreamReportError<DenseItemID<Epochs::Item>>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx>
{
    type ReportError = StreamSelectorReportError<ReportError<StreamID>>;

    fn report_error(
        &mut self,
        selected: &DenseItemID<Epochs::Item>
    ) -> Result<(), Self::ReportError> {
        trace!(target: "dispatch-selector",
               "reporting error to {}",
               selected);

        self.failure_id(selected)
    }
}

impl<Epochs, StreamID, Stream, Ctx> StreamRefresh<Ctx>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx>
{
    type RefreshError = Infallible;
    type RefreshRetry = Instant;

    #[inline]
    fn refresh(
        &mut self,
        _ctx: &mut Ctx
    ) -> Result<RetryResult<Option<Instant>>, Infallible> {
        Ok(RetryResult::Success(None))
    }

    #[inline]
    fn retry_refresh(
        &mut self,
        ctx: &mut Ctx,
        _when: Self::RefreshRetry
    ) -> Result<RetryResult<Option<Instant>>, Infallible> {
        error!(target: "dispatch-selector",
               "should not call retry_refresh");

        self.refresh(ctx)
    }

    #[inline]
    fn complete_refresh(
        &mut self,
        ctx: &mut Ctx,
        _errs: <Self::RefreshError as RecoverableError>::Completable
    ) -> Result<
        RetryResult<Option<Instant>, Self::RefreshRetry>,
        Self::RefreshError
    > {
        error!(target: "stream-selector",
               "should never call complete_refresh");

        self.refresh(ctx)
    }
}

impl<Epochs, StreamID, Stream, Ctx, Error> PushStreamReportError<Error>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx>,
    Error: ErrorReportInfo<DenseItemID<Epochs::Item>>
{
    type ReportError = StreamSelectorReportError<ReportError<StreamID>>;

    fn report_error(
        &mut self,
        error: &Error
    ) -> Result<(), Self::ReportError> {
        if let Some(selected) = error.report_info() {
            self.report_error(&selected)
        } else {
            Ok(())
        }
    }
}

impl<Epochs, StreamID, Stream, Ctx, Error>
    PushStreamReportBatchError<
        Error,
        StreamSelectorBatch<Epochs::Item, <Stream as PushStream<Ctx>>::BatchID>
    > for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx>
{
    type ReportBatchError = StreamSelectorReportError<ReportError<StreamID>>;

    fn report_error_with_batch(
        &mut self,
        batch: &StreamSelectorBatch<
            Epochs::Item,
            <Stream as PushStream<Ctx>>::BatchID
        >,
        _error: &Error
    ) -> Result<(), Self::ReportBatchError> {
        self.report_error(&batch.stream)
    }
}

impl<Msg, Epochs, StreamID, Stream, Ctx> PushStreamAdd<Msg, Ctx>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStreamAdd<Msg, Ctx>
{
    type AddError = SelectorBatchError<
        Epochs::Item,
        <Stream as PushStreamAdd<Msg, Ctx>>::AddError
    >;
    type AddRetry = <Stream as PushStreamAdd<Msg, Ctx>>::AddRetry;

    fn add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &Msg,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError> {
        self.batch_stream(batch)
            .map_err(|err| SelectorBatchError::Stream { err: err })?
            .add(ctx, flags, msg, &batch.batch_id)
            .map_err(|err| SelectorBatchError::Batch { batch: err })
    }

    fn retry_add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &Msg,
        batch: &Self::BatchID,
        retry: Self::AddRetry
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError> {
        self.batch_stream(batch)
            .map_err(|err| SelectorBatchError::Stream { err: err })?
            .retry_add(ctx, flags, msg, &batch.batch_id, retry)
            .map_err(|err| SelectorBatchError::Batch { batch: err })
    }

    fn complete_add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &Msg,
        batch: &Self::BatchID,
        err: <Self::AddError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError> {
        self.batch_stream(batch)
            .map_err(|err| SelectorBatchError::Stream { err: err })?
            .complete_add(ctx, flags, msg, &batch.batch_id, err)
            .map_err(|err| SelectorBatchError::Batch { batch: err })
    }
}

impl<Epochs, StreamID, Stream, Ctx> PushStreamPartyID
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Display + Default + Eq,
    StreamID: Clone + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx> + PushStreamPartyID
{
    type PartyID = <Stream as PushStreamPartyID>::PartyID;
}

impl<Epochs, StreamID, Stream, Ctx> PullStreamsOutput
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx> + PullStreamsOutput
{
    type PullStreams = NullPullStreams<()>;
}

impl<Epochs, StreamID, Stream, Ctx> PushStreamShared<Ctx>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx> + PushStreamShared<Ctx>,
    Stream::PartyID: Debug
{
    type AbortBatchRetry =
        SelectorAbortRetry<Epochs::Item, Stream::AbortBatchRetry>;
    type BatchPartiesError =
        SelectorBatchError<Epochs::Item, Stream::BatchPartiesError>;
    type BatchPartiesIter = Stream::BatchPartiesIter;
    type CreateBatchError = SelectionsError<
        SelectorBatchError<
            Epochs::Item,
            <Stream as PushStreamShared<Ctx>>::CreateBatchError
        >,
        ()
    >;
    type CreateBatchRetry = <Stream as PushStreamShared<Ctx>>::CreateBatchRetry;
    type IndefParties = Stream::IndefParties;
    type SelectError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            DispatchSelectorSelectError<StreamID>,
            Vec<<Stream as PushStreamPartyID>::PartyID>,
            <Stream as PushStreamShared<Ctx>>::SelectError,
            Epochs::Item
        >
    >;
    type SelectRetry = SelectorBatchSelectError<
        Instant,
        Vec<<Stream as PushStreamPartyID>::PartyID>,
        <Stream as PushStreamShared<Ctx>>::SelectRetry,
        Epochs::Item
    >;
    type Selections = SelectorSelections<
        DenseItemID<Epochs::Item>,
        <Stream as PushStreamShared<Ctx>>::Selections
    >;
    type StartBatchError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            DispatchSelectorSelectError<StreamID>,
            Vec<<Stream as PushStreamPartyID>::PartyID>,
            <Stream as PushStreamShared<Ctx>>::StartBatchError,
            Epochs::Item
        >
    >;
    type StartBatchRetry = SelectorBatchSelectError<
        Instant,
        Vec<<Stream as PushStreamPartyID>::PartyID>,
        <Stream as PushStreamShared<Ctx>>::StartBatchRetry,
        Epochs::Item
    >;
    type StartBatchStreamBatches =
        <Stream as PushStreamShared<Ctx>>::StartBatchStreamBatches;

    #[inline]
    fn empty_selections_with_capacity(size: usize) -> Self::Selections {
        SelectorSelections {
            inner: Stream::empty_selections_with_capacity(size),
            id: None
        }
    }

    #[inline]
    fn empty_batches_with_capacity(
        size: usize
    ) -> Self::StartBatchStreamBatches {
        Stream::empty_batches_with_capacity(size)
    }

    fn batch_parties(
        &self,
        batch_id: &Self::BatchID
    ) -> Result<Self::BatchPartiesIter, Self::BatchPartiesError> {
        self.batch_stream(batch_id)
            .map_err(|err| SelectorBatchError::Stream { err: err })?
            .batch_parties(&batch_id.batch_id)
            .map_err(|err| SelectorBatchError::Batch { batch: err })
    }

    fn select<'a, I>(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections,
        parties: I
    ) -> (
        Result<
            RetryIndefResult<
                Vec<Self::PartyID>,
                Self::SelectRetry,
                Parties<Self::IndefParties>
            >,
            Self::SelectError
        >,
        Option<NullPullStreams<()>>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a {
        trace!(target: "dispatch-selector",
               "selecting shared stream");

        // Try to select a stream.
        match self.select_stream() {
            // We succeeded, now create a batch on that stream.
            Ok(RetryIndefResult::Success((mut stream, id))) => {
                debug!(target: "dispatch-selector",
                       "selected substream {}",
                       id);

                selections.id = Some(id.clone());

                // XXX this indicates a less than ideal API, we
                // should not be ignoring streams reported from the
                // next layer down.
                match stream
                    .select(ctx, &mut selections.inner, parties)
                    .0
                    .map_err(|err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: id.clone(),
                            stream: err
                        }
                    }) {
                    // We succeeded.
                    Ok(RetryIndefResult::Success(out)) => {
                        (Ok(RetryIndefResult::Success(out)), None)
                    }
                    // We got a retry when selecting on the inner stream.
                    Ok(RetryIndefResult::Retry(retry)) => (
                        Ok(RetryIndefResult::Retry(
                            SelectorBatchSelectError::Stream {
                                selected: id,
                                stream: retry
                            }
                        )),
                        None
                    ),
                    Ok(RetryIndefResult::Indef(parties)) => {
                        (Ok(RetryIndefResult::Indef(parties)), None)
                    }
                    Err(err) => (Err(err), None)
                }
            }
            // We got a retry for selecting the stream.
            Ok(RetryIndefResult::Retry(retry)) => (
                Ok(RetryIndefResult::Retry(SelectorBatchSelectError::Select {
                    parties: parties.cloned().collect(),
                    select: retry
                })),
                None
            ),
            Ok(RetryIndefResult::Indef(())) => {
                (Ok(RetryIndefResult::Indef(Parties::All)), None)
            }
            Err(err) => (
                Err(SelectorBatchError::Batch {
                    batch: SelectorBatchSelectError::Select {
                        parties: parties.cloned().collect(),
                        select: err
                    }
                }),
                None
            )
        }
    }

    fn retry_select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections,
        retry: Self::SelectRetry
    ) -> (
        Result<
            RetryIndefResult<
                Vec<Self::PartyID>,
                Self::SelectRetry,
                Parties<Self::IndefParties>
            >,
            Self::SelectError
        >,
        Option<NullPullStreams<()>>
    ) {
        trace!(target: "dispatch-selector",
               "retrying shared stream selection");

        match retry {
            // We got a retry in the select phase; just restart the whole thing.
            SelectorBatchSelectError::Select { parties, .. } => {
                self.select(ctx, selections, parties.iter())
            }
            // We got a retry once the stream was selected.
            SelectorBatchSelectError::Stream {
                selected,
                stream: retry,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .retry_select(ctx, &mut selections.inner, retry)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        Ok(res) => (
                            Ok(res.map_retry(|retry| {
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            })),
                            None
                        ),
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }

    fn complete_select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections,
        err: <Self::SelectError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<
                Vec<Self::PartyID>,
                Self::SelectRetry,
                Parties<Self::IndefParties>
            >,
            Self::SelectError
        >,
        Option<NullPullStreams<()>>
    ) {
        trace!(target: "dispatch-selector",
               "completing shared stream selection");

        match err {
            // This is here as a placeholder; this type is
            // uninhabited, and Rust > 1.81 clippy generates an error
            // for this.
            SelectorBatchSelectError::Select { .. } => {
                panic!("Impossible case!")
            }
            SelectorBatchSelectError::Stream {
                selected,
                stream: err,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .complete_select(ctx, &mut selections.inner, err)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        Ok(res) => (
                            Ok(res.map_retry(|retry| {
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            })),
                            None
                        ),
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }

    fn create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    > {
        let selected = match &selections.id {
            Some(selections) => Ok(selections),
            None => Err(SelectionsError::NoSelections { info: () })
        }?;
        let mut stream = self.dense_id_stream(selected).map_err(|err| {
            SelectionsError::Inner {
                inner: SelectorBatchError::Stream { err: err }
            }
        })?;

        Ok(stream
            .create_batch(ctx, batches, &selections.inner)
            .map_err(|err| SelectionsError::Inner {
                inner: SelectorBatchError::Batch { batch: err }
            })?
            .map(|batch_id| StreamSelectorBatch {
                stream: selected.clone(),
                batch_id: batch_id
            }))
    }

    fn retry_create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections,
        retry: Self::CreateBatchRetry
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    > {
        let selected = match &selections.id {
            Some(selections) => Ok(selections),
            None => Err(SelectionsError::NoSelections { info: () })
        }?;
        let mut stream = self.dense_id_stream(selected).map_err(|err| {
            SelectionsError::Inner {
                inner: SelectorBatchError::Stream { err: err }
            }
        })?;

        Ok(stream
            .retry_create_batch(ctx, batches, &selections.inner, retry)
            .map_err(|err| SelectionsError::Inner {
                inner: SelectorBatchError::Batch { batch: err }
            })?
            .map(|batch_id| StreamSelectorBatch {
                stream: selected.clone(),
                batch_id: batch_id
            }))
    }

    fn complete_create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections,
        err: <Self::CreateBatchError as RecoverableError>::Completable
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    > {
        let selected = match &selections.id {
            Some(selections) => Ok(selections),
            None => Err(SelectionsError::NoSelections { info: () })
        }?;
        let mut stream = self.dense_id_stream(selected).map_err(|err| {
            SelectionsError::Inner {
                inner: SelectorBatchError::Stream { err: err }
            }
        })?;

        Ok(stream
            .complete_create_batch(ctx, batches, &selections.inner, err)
            .map_err(|err| SelectionsError::Inner {
                inner: SelectorBatchError::Batch { batch: err }
            })?
            .map(|batch_id| StreamSelectorBatch {
                stream: selected.clone(),
                batch_id: batch_id
            }))
    }

    fn start_batch<'a, I>(
        &mut self,
        ctx: &mut Ctx,
        parties: I
    ) -> (
        Result<
            RetryIndefResult<
                Self::BatchID,
                Self::StartBatchRetry,
                Parties<Self::IndefParties>
            >,
            Self::StartBatchError
        >,
        Option<NullPullStreams<()>>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a {
        // Try to select a stream.
        match self.select_stream() {
            // We succeeded, now create a batch on that stream.
            Ok(RetryIndefResult::Success((mut stream, id))) => {
                // XXX this indicates a less than ideal API, we
                // should not be ignoring streams reported from the
                // next layer down.
                let (res, _) = stream.start_batch(ctx, parties);

                (
                    res.map_err(|err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: id.clone(),
                            stream: err
                        }
                    })
                    .map(|res| {
                        res.map_retry(|retry| {
                            SelectorBatchSelectError::Stream {
                                selected: id.clone(),
                                stream: retry
                            }
                        })
                        .map(|batch_id| {
                            StreamSelectorBatch {
                                stream: id,
                                batch_id: batch_id
                            }
                        })
                    }),
                    None
                )
            }
            // We got a retry for selecting the stream.
            Ok(RetryIndefResult::Retry(retry)) => (
                Ok(RetryIndefResult::Retry(SelectorBatchSelectError::Select {
                    parties: parties.cloned().collect(),
                    select: retry
                })),
                None
            ),
            Ok(RetryIndefResult::Indef(())) => {
                (Ok(RetryIndefResult::Indef(Parties::All)), None)
            }
            Err(err) => (
                Err(SelectorBatchError::Batch {
                    batch: SelectorBatchSelectError::Select {
                        parties: parties.cloned().collect(),
                        select: err
                    }
                }),
                None
            )
        }
    }

    fn retry_start_batch(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::StartBatchRetry
    ) -> (
        Result<
            RetryIndefResult<
                Self::BatchID,
                Self::StartBatchRetry,
                Parties<Self::IndefParties>
            >,
            Self::StartBatchError
        >,
        Option<NullPullStreams<()>>
    ) {
        match retry {
            // We got a retry in the select phase; just restart the whole thing.
            SelectorBatchSelectError::Select { parties, .. } => {
                self.start_batch(ctx, parties.iter())
            }
            // We got a retry once the stream was selected.
            SelectorBatchSelectError::Stream {
                selected,
                stream: retry,
                ..
            } => match self
                .dense_id_stream(&selected)
                .map_err(|err| SelectorBatchError::Stream { err: err })
            {
                Ok(mut stream) => match stream
                    .retry_start_batch(ctx, retry)
                    .0
                    .map_err(|err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: selected.clone(),
                            stream: err
                        }
                    }) {
                    // We created the batch, wrap it up and return it.
                    Ok(RetryIndefResult::Success(batch_id)) => (
                        Ok(RetryIndefResult::Success(StreamSelectorBatch {
                            stream: selected,
                            batch_id: batch_id
                        })),
                        None
                    ),
                    // We have to retry again.
                    Ok(RetryIndefResult::Retry(retry)) => (
                        Ok(RetryIndefResult::Retry(
                            SelectorBatchSelectError::Stream {
                                selected: selected,
                                stream: retry
                            }
                        )),
                        None
                    ),
                    Ok(RetryIndefResult::Indef(parties)) => {
                        (Ok(RetryIndefResult::Indef(parties)), None)
                    }
                    Err(err) => (Err(err), None)
                },
                Err(err) => (Err(err), None)
            }
        }
    }

    fn complete_start_batch(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::StartBatchError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<
                Self::BatchID,
                Self::StartBatchRetry,
                Parties<Self::IndefParties>
            >,
            Self::StartBatchError
        >,
        Option<NullPullStreams<()>>
    ) {
        match err {
            SelectorBatchSelectError::Stream {
                selected,
                stream: err,
                ..
            } => match self
                .dense_id_stream(&selected)
                .map_err(|err| SelectorBatchError::Stream { err: err })
            {
                Ok(mut stream) => match stream
                    .complete_start_batch(ctx, err)
                    .0
                    .map_err(|err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: selected.clone(),
                            stream: err
                        }
                    }) {
                    // We created the batch, wrap it up and return it.
                    Ok(RetryIndefResult::Success(batch_id)) => (
                        Ok(RetryIndefResult::Success(StreamSelectorBatch {
                            stream: selected,
                            batch_id: batch_id
                        })),
                        None
                    ),
                    // We have to retry again.
                    Ok(RetryIndefResult::Retry(retry)) => (
                        Ok(RetryIndefResult::Retry(
                            SelectorBatchSelectError::Stream {
                                selected: selected,
                                stream: retry
                            }
                        )),
                        None
                    ),
                    Ok(RetryIndefResult::Indef(parties)) => {
                        (Ok(RetryIndefResult::Indef(parties)), None)
                    }
                    Err(err) => (Err(err), None)
                },
                Err(err) => (Err(err), None)
            }
        }
    }

    #[inline]
    fn abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        err: <Self::StartBatchError as RecoverableError>::Permanent
    ) -> RetryResult<
        (),
        SelectorAbortRetry<Epochs::Item, Stream::AbortBatchRetry>
    > {
        if let SelectorBatchError::Batch {
            batch:
                SelectorBatchSelectError::Stream {
                    selected,
                    stream: err,
                    ..
                }
        } = err
        {
            match self.dense_id_stream(&selected) {
                Ok(mut stream) => stream
                    .abort_start_batch(ctx, flags, err)
                    .map_retry(|retry| SelectorAbortRetry {
                        selected: selected,
                        stream: retry
                    }),
                Err(err) => {
                    error!(target: "dispatch-selector",
                           "error aborting create batch on stream {}: {}",
                           selected, err);

                    RetryResult::Success(())
                }
            }
        } else {
            RetryResult::Success(())
        }
    }

    #[inline]
    fn retry_abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        retry: SelectorAbortRetry<Epochs::Item, Stream::AbortBatchRetry>
    ) -> RetryResult<
        (),
        SelectorAbortRetry<Epochs::Item, Stream::AbortBatchRetry>
    > {
        let (selected, retry) = retry.take();

        match self.dense_id_stream(&selected) {
            Ok(mut stream) => stream
                .retry_abort_start_batch(ctx, flags, retry)
                .map_retry(|retry| SelectorAbortRetry {
                    selected: selected,
                    stream: retry
                }),
            Err(err) => {
                error!(target: "dispatch-selector",
                       "error aborting create batch on stream {}: {}",
                       selected, err);

                RetryResult::Success(())
            }
        }
    }
}

impl<Epochs, StreamID, Stream, Ctx> PushStreamPrivate<Ctx>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx> + PushStreamPrivate<Ctx>
{
    type AbortBatchRetry =
        SelectorAbortRetry<Epochs::Item, Stream::AbortBatchRetry>;
    type CreateBatchError = SelectionsError<
        SelectorBatchError<
            Epochs::Item,
            <Stream as PushStreamPrivate<Ctx>>::CreateBatchError
        >,
        ()
    >;
    type CreateBatchRetry =
        <Stream as PushStreamPrivate<Ctx>>::CreateBatchRetry;
    type SelectError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            DispatchSelectorSelectError<StreamID>,
            (),
            <Stream as PushStreamPrivate<Ctx>>::SelectError,
            Epochs::Item
        >
    >;
    type SelectRetry = SelectorBatchSelectError<
        Instant,
        (),
        <Stream as PushStreamPrivate<Ctx>>::SelectRetry,
        Epochs::Item
    >;
    type Selections = SelectorSelections<
        DenseItemID<Epochs::Item>,
        <Stream as PushStreamPrivate<Ctx>>::Selections
    >;
    type StartBatchError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            DispatchSelectorSelectError<StreamID>,
            (),
            <Stream as PushStreamPrivate<Ctx>>::StartBatchError,
            Epochs::Item
        >
    >;
    type StartBatchRetry = SelectorBatchSelectError<
        Instant,
        (),
        <Stream as PushStreamPrivate<Ctx>>::StartBatchRetry,
        Epochs::Item
    >;
    type StartBatchStreamBatches =
        <Stream as PushStreamPrivate<Ctx>>::StartBatchStreamBatches;

    #[inline]
    fn empty_selections_with_capacity(size: usize) -> Self::Selections {
        SelectorSelections {
            inner: Stream::empty_selections_with_capacity(size),
            id: None
        }
    }

    #[inline]
    fn empty_batches_with_capacity(
        size: usize
    ) -> Self::StartBatchStreamBatches {
        Stream::empty_batches_with_capacity(size)
    }

    fn select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<NullPullStreams<()>>
    ) {
        trace!(target: "dispatch-selector",
               "selecting private stream");

        // Try to select a stream.
        match self.select_stream() {
            // We succeeded, now create a batch on that stream.
            Ok(RetryIndefResult::Success((mut stream, id))) => {
                debug!(target: "dispatch-selector",
                       "selected substream {}",
                       id);

                selections.id = Some(id.clone());

                // XXX this indicates a less than ideal API, we
                // should not be ignoring streams reported from the
                // next layer down.
                match stream.select(ctx, &mut selections.inner).0.map_err(
                    |err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: id.clone(),
                            stream: err
                        }
                    }
                ) {
                    // We succeeded.
                    Ok(RetryIndefResult::Success(out)) => {
                        (Ok(RetryIndefResult::Success(out)), None)
                    }
                    // We got a retry when selecting on the inner stream.
                    Ok(RetryIndefResult::Retry(retry)) => (
                        Ok(RetryIndefResult::Retry(
                            SelectorBatchSelectError::Stream {
                                selected: id,
                                stream: retry
                            }
                        )),
                        None
                    ),
                    Ok(RetryIndefResult::Indef(parties)) => {
                        (Ok(RetryIndefResult::Indef(parties)), None)
                    }
                    Err(err) => (Err(err), None)
                }
            }
            // We got a retry for selecting the stream.
            Ok(RetryIndefResult::Retry(retry)) => (
                Ok(RetryIndefResult::Retry(SelectorBatchSelectError::Select {
                    parties: (),
                    select: retry
                })),
                None
            ),
            Ok(RetryIndefResult::Indef(())) => {
                (Ok(RetryIndefResult::Indef(())), None)
            }
            Err(err) => (
                Err(SelectorBatchError::Batch {
                    batch: SelectorBatchSelectError::Select {
                        parties: (),
                        select: err
                    }
                }),
                None
            )
        }
    }

    fn retry_select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections,
        retry: Self::SelectRetry
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<NullPullStreams<()>>
    ) {
        trace!(target: "dispatch-selector",
               "retrying private stream selection");

        match retry {
            // We got a retry in the select phase; just restart the whole thing.
            SelectorBatchSelectError::Select { .. } => {
                self.select(ctx, selections)
            }
            // We got a retry once the stream was selected.
            SelectorBatchSelectError::Stream {
                selected,
                stream: retry,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .retry_select(ctx, &mut selections.inner, retry)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        Ok(res) => (
                            Ok(res.map_retry(|retry| {
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            })),
                            None
                        ),
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }

    fn complete_select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections,
        err: <Self::SelectError as RecoverableError>::Completable
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<NullPullStreams<()>>
    ) {
        trace!(target: "dispatch-selector",
               "completing private stream selection");

        match err {
            SelectorBatchSelectError::Stream {
                selected,
                stream: err,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .complete_select(ctx, &mut selections.inner, err)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        Ok(res) => (
                            Ok(res.map_retry(|retry| {
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            })),
                            None
                        ),
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }

    fn create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    > {
        let selected = match &selections.id {
            Some(selections) => Ok(selections),
            None => Err(SelectionsError::NoSelections { info: () })
        }?;
        let mut stream = self.dense_id_stream(selected).map_err(|err| {
            SelectionsError::Inner {
                inner: SelectorBatchError::Stream { err: err }
            }
        })?;

        Ok(stream
            .create_batch(ctx, batches, &selections.inner)
            .map_err(|err| SelectionsError::Inner {
                inner: SelectorBatchError::Batch { batch: err }
            })?
            .map(|batch_id| StreamSelectorBatch {
                stream: selected.clone(),
                batch_id: batch_id
            }))
    }

    fn retry_create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections,
        retry: Self::CreateBatchRetry
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    > {
        let selected = match &selections.id {
            Some(selections) => Ok(selections),
            None => Err(SelectionsError::NoSelections { info: () })
        }?;
        let mut stream = self.dense_id_stream(selected).map_err(|err| {
            SelectionsError::Inner {
                inner: SelectorBatchError::Stream { err: err }
            }
        })?;

        Ok(stream
            .retry_create_batch(ctx, batches, &selections.inner, retry)
            .map_err(|err| SelectionsError::Inner {
                inner: SelectorBatchError::Batch { batch: err }
            })?
            .map(|batch_id| StreamSelectorBatch {
                stream: selected.clone(),
                batch_id: batch_id
            }))
    }

    fn complete_create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections,
        err: <Self::CreateBatchError as RecoverableError>::Completable
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    > {
        let selected = match &selections.id {
            Some(selections) => Ok(selections),
            None => Err(SelectionsError::NoSelections { info: () })
        }?;
        let mut stream = self.dense_id_stream(selected).map_err(|err| {
            SelectionsError::Inner {
                inner: SelectorBatchError::Stream { err: err }
            }
        })?;

        Ok(stream
            .complete_create_batch(ctx, batches, &selections.inner, err)
            .map_err(|err| SelectionsError::Inner {
                inner: SelectorBatchError::Batch { batch: err }
            })?
            .map(|batch_id| StreamSelectorBatch {
                stream: selected.clone(),
                batch_id: batch_id
            }))
    }

    fn start_batch(
        &mut self,
        ctx: &mut Ctx
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<NullPullStreams<()>>
    ) {
        // Try to select a stream.
        match self.select_stream() {
            // We succeeded, now create a batch on that stream.
            Ok(RetryIndefResult::Success((mut stream, id))) => {
                // XXX this indicates a less than ideal API, we
                // should not be ignoring streams reported from the
                // next layer down.
                let (res, _) = stream.start_batch(ctx);

                (
                    res.map_err(|err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: id.clone(),
                            stream: err
                        }
                    })
                    .map(|res| {
                        res.map_retry(|retry| {
                            SelectorBatchSelectError::Stream {
                                selected: id.clone(),
                                stream: retry
                            }
                        })
                        .map(|batch_id| {
                            StreamSelectorBatch {
                                stream: id,
                                batch_id: batch_id
                            }
                        })
                    }),
                    None
                )
            }
            // We got a retry for selecting the stream.
            Ok(RetryIndefResult::Retry(retry)) => (
                Ok(RetryIndefResult::Retry(SelectorBatchSelectError::Select {
                    parties: (),
                    select: retry
                })),
                None
            ),
            Ok(RetryIndefResult::Indef(())) => {
                (Ok(RetryIndefResult::Indef(())), None)
            }
            Err(err) => (
                Err(SelectorBatchError::Batch {
                    batch: SelectorBatchSelectError::Select {
                        parties: (),
                        select: err
                    }
                }),
                None
            )
        }
    }

    fn retry_start_batch(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::StartBatchRetry
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<NullPullStreams<()>>
    ) {
        match retry {
            // We got a retry in the select phase; just restart the whole thing.
            SelectorBatchSelectError::Select { .. } => self.start_batch(ctx),
            // We got a retry once the stream was selected.
            SelectorBatchSelectError::Stream {
                selected,
                stream: retry,
                ..
            } => match self
                .dense_id_stream(&selected)
                .map_err(|err| SelectorBatchError::Stream { err: err })
            {
                Ok(mut stream) => match stream
                    .retry_start_batch(ctx, retry)
                    .0
                    .map_err(|err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: selected.clone(),
                            stream: err
                        }
                    }) {
                    // We created the batch, wrap it up and return it.
                    Ok(RetryIndefResult::Success(batch_id)) => (
                        Ok(RetryIndefResult::Success(StreamSelectorBatch {
                            stream: selected,
                            batch_id: batch_id
                        })),
                        None
                    ),
                    // We have to retry again.
                    Ok(RetryIndefResult::Retry(retry)) => (
                        Ok(RetryIndefResult::Retry(
                            SelectorBatchSelectError::Stream {
                                selected: selected,
                                stream: retry
                            }
                        )),
                        None
                    ),
                    Ok(RetryIndefResult::Indef(parties)) => {
                        (Ok(RetryIndefResult::Indef(parties)), None)
                    }
                    Err(err) => (Err(err), None)
                },
                Err(err) => (Err(err), None)
            }
        }
    }

    fn complete_start_batch(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::StartBatchError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<NullPullStreams<()>>
    ) {
        match err {
            SelectorBatchSelectError::Stream {
                selected,
                stream: err,
                ..
            } => match self
                .dense_id_stream(&selected)
                .map_err(|err| SelectorBatchError::Stream { err: err })
            {
                Ok(mut stream) => match stream
                    .complete_start_batch(ctx, err)
                    .0
                    .map_err(|err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: selected.clone(),
                            stream: err
                        }
                    }) {
                    // We created the batch, wrap it up and return it.
                    Ok(RetryIndefResult::Success(batch_id)) => (
                        Ok(RetryIndefResult::Success(StreamSelectorBatch {
                            stream: selected,
                            batch_id: batch_id
                        })),
                        None
                    ),
                    // We have to retry again.
                    Ok(RetryIndefResult::Retry(retry)) => (
                        Ok(RetryIndefResult::Retry(
                            SelectorBatchSelectError::Stream {
                                selected: selected,
                                stream: retry
                            }
                        )),
                        None
                    ),
                    Ok(RetryIndefResult::Indef(parties)) => {
                        (Ok(RetryIndefResult::Indef(parties)), None)
                    }
                    Err(err) => (Err(err), None)
                },
                Err(err) => (Err(err), None)
            }
        }
    }

    #[inline]
    fn abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        err: <Self::StartBatchError as RecoverableError>::Permanent
    ) -> RetryResult<
        (),
        SelectorAbortRetry<Epochs::Item, Stream::AbortBatchRetry>
    > {
        if let SelectorBatchError::Batch {
            batch:
                SelectorBatchSelectError::Stream {
                    selected,
                    stream: err,
                    ..
                }
        } = err
        {
            match self.dense_id_stream(&selected) {
                Ok(mut stream) => stream
                    .abort_start_batch(ctx, flags, err)
                    .map_retry(|retry| SelectorAbortRetry {
                        selected: selected,
                        stream: retry
                    }),
                Err(err) => {
                    error!(target: "dispatch-selector",
                           "error aborting create batch on stream {}: {}",
                           selected, err);

                    RetryResult::Success(())
                }
            }
        } else {
            RetryResult::Success(())
        }
    }

    #[inline]
    fn retry_abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        retry: SelectorAbortRetry<Epochs::Item, Stream::AbortBatchRetry>
    ) -> RetryResult<
        (),
        SelectorAbortRetry<Epochs::Item, Stream::AbortBatchRetry>
    > {
        let (selected, retry) = retry.take();

        match self.dense_id_stream(&selected) {
            Ok(mut stream) => stream
                .retry_abort_start_batch(ctx, flags, retry)
                .map_retry(|retry| SelectorAbortRetry {
                    selected: selected,
                    stream: retry
                }),
            Err(err) => {
                error!(target: "dispatch-selector",
                       "error aborting create batch on stream {}: {}",
                       selected, err);

                RetryResult::Success(())
            }
        }
    }
}

impl<Epochs, StreamID, Stream, Ctx> LargeObjStream<Ctx>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx> + LargeObjStream<Ctx>
{
    type Frags = <Stream as LargeObjStream<Ctx>>::Frags;
    type Parties = Stream::Parties;
    type PushFragError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            DispatchSelectorSelectError<StreamID>,
            (),
            <Stream as LargeObjStream<Ctx>>::PushFragError,
            Epochs::Item
        >
    >;
    type PushFragRetry = SelectorBatchSelectError<
        Instant,
        (),
        <Stream as LargeObjStream<Ctx>>::PushFragRetry,
        Epochs::Item
    >;

    fn push_frags(
        &mut self,
        ctx: &mut Ctx,
        id: LargeObjID,
        frags: &mut Self::Frags
    ) -> (
        Result<
            RetryIndefResult<
                (Option<Instant>, Self::Parties),
                Self::PushFragRetry,
                Parties<Self::Parties>
            >,
            Self::PushFragError
        >,
        Option<NullPullStreams<()>>
    ) {
        match self
            .select_stream()
            .map_err(|err| SelectorBatchError::Batch {
                batch: SelectorBatchSelectError::Select {
                    select: err,
                    parties: ()
                }
            }) {
            // We succeeded, now push frags on that stream.
            Ok(RetryIndefResult::Success((mut stream, selected))) => {
                debug!(target: "dispatch-selector",
                       "selected substream {}",
                       selected);

                // XXX this indicates a less than ideal API, we
                // should not be ignoring streams reported from the
                // next layer down.
                match stream.push_frags(ctx, id, frags).0.map_err(|err| {
                    SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: selected.clone(),
                            stream: err
                        }
                    }
                }) {
                    // We succeeded.
                    Ok(RetryIndefResult::Success(out)) => {
                        (Ok(RetryIndefResult::Success(out)), None)
                    }
                    // We got a retry when selecting on the inner stream.
                    Ok(RetryIndefResult::Retry(retry)) => (
                        Ok(RetryIndefResult::Retry(
                            SelectorBatchSelectError::Stream {
                                selected: selected,
                                stream: retry
                            }
                        )),
                        None
                    ),
                    Ok(RetryIndefResult::Indef(parties)) => {
                        (Ok(RetryIndefResult::Indef(parties)), None)
                    }
                    Err(err) => (Err(err), None)
                }
            }
            // We got a retry for selecting the stream.
            Ok(RetryIndefResult::Retry(retry)) => (
                Ok(RetryIndefResult::Retry(SelectorBatchSelectError::Select {
                    parties: (),
                    select: retry
                })),
                None
            ),
            Ok(RetryIndefResult::Indef(())) => {
                (Ok(RetryIndefResult::Indef(Parties::All)), None)
            }
            Err(err) => (Err(err), None)
        }
    }

    fn retry_push_frags(
        &mut self,
        ctx: &mut Ctx,
        id: LargeObjID,
        frags: &mut Self::Frags,
        retry: Self::PushFragRetry
    ) -> (
        Result<
            RetryIndefResult<
                (Option<Instant>, Self::Parties),
                Self::PushFragRetry,
                Parties<Self::Parties>
            >,
            Self::PushFragError
        >,
        Option<NullPullStreams<()>>
    ) {
        match retry {
            // We got a retry in the select phase; just restart the whole thing.
            SelectorBatchSelectError::Select { .. } => {
                self.push_frags(ctx, id, frags)
            }
            // We got a retry once the stream was selected.
            SelectorBatchSelectError::Stream {
                selected,
                stream: retry,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .retry_push_frags(ctx, id, frags, retry)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        Ok(res) => (
                            Ok(res.map_retry(|retry| {
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            })),
                            None
                        ),
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }

    fn complete_push_frags(
        &mut self,
        ctx: &mut Ctx,
        id: LargeObjID,
        frags: &mut Self::Frags,
        err: <Self::PushFragError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<
                (Option<Instant>, Self::Parties),
                Self::PushFragRetry,
                Parties<Self::Parties>
            >,
            Self::PushFragError
        >,
        Option<NullPullStreams<()>>
    ) {
        match err {
            SelectorBatchSelectError::Stream {
                selected,
                stream: err,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .complete_push_frags(ctx, id, frags, err)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        Ok(res) => (
                            Ok(res.map_retry(|retry| {
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            })),
                            None
                        ),
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }
}

impl<H, Epochs, StreamID, Stream, Ctx> LargeObjOfferStream<H, Ctx>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    H: HashID,
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx> + LargeObjOfferStream<H, Ctx>
{
    type PushOfferError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            DispatchSelectorSelectError<StreamID>,
            (),
            <Stream as LargeObjOfferStream<H, Ctx>>::PushOfferError,
            Epochs::Item
        >
    >;
    type PushOfferRetry = SelectorBatchSelectError<
        Instant,
        (),
        <Stream as LargeObjOfferStream<H, Ctx>>::PushOfferRetry,
        Epochs::Item
    >;

    fn push_offer(
        &mut self,
        ctx: &mut Ctx,
        hash: H,
        frags: &mut Self::Frags
    ) -> (
        Result<
            RetryIndefResult<
                (Option<Instant>, Self::Parties),
                Self::PushOfferRetry,
                Parties<Self::Parties>
            >,
            Self::PushOfferError
        >,
        Option<NullPullStreams<()>>
    ) {
        match self
            .select_stream()
            .map_err(|err| SelectorBatchError::Batch {
                batch: SelectorBatchSelectError::Select {
                    select: err,
                    parties: ()
                }
            }) {
            // We succeeded, now push frags on that stream.
            Ok(RetryIndefResult::Success((mut stream, selected))) => {
                debug!(target: "dispatch-selector",
                       "selected substream {}",
                       selected);

                // XXX this indicates a less than ideal API, we
                // should not be ignoring streams reported from the
                // next layer down.
                match stream.push_offer(ctx, hash, frags).0.map_err(|err| {
                    SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: selected.clone(),
                            stream: err
                        }
                    }
                }) {
                    // We succeeded.
                    Ok(RetryIndefResult::Success(out)) => {
                        (Ok(RetryIndefResult::Success(out)), None)
                    }
                    // We got a retry when selecting on the inner stream.
                    Ok(RetryIndefResult::Retry(retry)) => (
                        Ok(RetryIndefResult::Retry(
                            SelectorBatchSelectError::Stream {
                                selected: selected,
                                stream: retry
                            }
                        )),
                        None
                    ),
                    Ok(RetryIndefResult::Indef(parties)) => {
                        (Ok(RetryIndefResult::Indef(parties)), None)
                    }
                    Err(err) => (Err(err), None)
                }
            }
            // We got a retry for selecting the stream.
            Ok(RetryIndefResult::Retry(retry)) => (
                Ok(RetryIndefResult::Retry(SelectorBatchSelectError::Select {
                    parties: (),
                    select: retry
                })),
                None
            ),
            Ok(RetryIndefResult::Indef(())) => {
                (Ok(RetryIndefResult::Indef(Parties::All)), None)
            }
            Err(err) => (Err(err), None)
        }
    }

    fn retry_push_offer(
        &mut self,
        ctx: &mut Ctx,
        hash: H,
        frags: &mut Self::Frags,
        retry: Self::PushOfferRetry
    ) -> (
        Result<
            RetryIndefResult<
                (Option<Instant>, Self::Parties),
                Self::PushOfferRetry,
                Parties<Self::Parties>
            >,
            Self::PushOfferError
        >,
        Option<NullPullStreams<()>>
    ) {
        match retry {
            // We got a retry in the select phase; just restart the whole thing.
            SelectorBatchSelectError::Select { .. } => {
                self.push_offer(ctx, hash, frags)
            }
            // We got a retry once the stream was selected.
            SelectorBatchSelectError::Stream {
                selected,
                stream: retry,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .retry_push_offer(ctx, hash, frags, retry)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        Ok(res) => (
                            Ok(res.map_retry(|retry| {
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            })),
                            None
                        ),
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }

    fn complete_push_offer(
        &mut self,
        ctx: &mut Ctx,
        hash: H,
        frags: &mut Self::Frags,
        err: <Self::PushOfferError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<
                (Option<Instant>, Self::Parties),
                Self::PushOfferRetry,
                Parties<Self::Parties>
            >,
            Self::PushOfferError
        >,
        Option<NullPullStreams<()>>
    ) {
        match err {
            SelectorBatchSelectError::Stream {
                selected,
                stream: err,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .complete_push_offer(ctx, hash, frags, err)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        Ok(res) => (
                            Ok(res.map_retry(|retry| {
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            })),
                            None
                        ),
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }
}

impl<Msg, Epochs, StreamID, Stream, Ctx> PushStreamPrivateSingle<Msg, Ctx>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx> + PushStreamPrivateSingle<Msg, Ctx>
{
    type CancelPushError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            DispatchSelectorSelectError<StreamID>,
            (),
            <Stream as PushStreamPrivateSingle<Msg, Ctx>>::CancelPushError,
            Epochs::Item
        >
    >;
    type CancelPushRetry = SelectorBatchSelectError<
        Instant,
        (),
        <Stream as PushStreamPrivateSingle<Msg, Ctx>>::CancelPushRetry,
        Epochs::Item
    >;
    type PushError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            DispatchSelectorSelectError<StreamID>,
            (),
            <Stream as PushStreamPrivateSingle<Msg, Ctx>>::PushError,
            Epochs::Item
        >
    >;
    type PushRetry = SelectorBatchSelectError<
        Instant,
        (),
        <Stream as PushStreamPrivateSingle<Msg, Ctx>>::PushRetry,
        Epochs::Item
    >;

    fn push(
        &mut self,
        ctx: &mut Ctx,
        msg: &Msg
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<NullPullStreams<()>>
    ) {
        match self
            .select_stream()
            .map_err(|err| SelectorBatchError::Batch {
                batch: SelectorBatchSelectError::Select {
                    select: err,
                    parties: ()
                }
            }) {
            // We succeeded, now push frags on that stream.
            Ok(RetryIndefResult::Success((mut stream, id))) => {
                debug!(target: "dispatch-selector",
                       "selected substream {}",
                       id);

                // XXX this indicates a less than ideal API, we
                // should not be ignoring streams reported from the
                // next layer down.
                match stream.push(ctx, msg).0.map_err(|err| {
                    SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: id.clone(),
                            stream: err
                        }
                    }
                }) {
                    // We succeeded.
                    Ok(RetryIndefResult::Success(batch_id)) => (
                        Ok(RetryIndefResult::Success(StreamSelectorBatch {
                            stream: id,
                            batch_id: batch_id
                        })),
                        None
                    ),
                    // We got a retry when selecting on the inner stream.
                    Ok(RetryIndefResult::Retry(retry)) => (
                        Ok(RetryIndefResult::Retry(
                            SelectorBatchSelectError::Stream {
                                selected: id,
                                stream: retry
                            }
                        )),
                        None
                    ),
                    Ok(RetryIndefResult::Indef(parties)) => {
                        (Ok(RetryIndefResult::Indef(parties)), None)
                    }
                    Err(err) => (Err(err), None)
                }
            }
            // We got a retry for selecting the stream.
            Ok(RetryIndefResult::Retry(retry)) => (
                Ok(RetryIndefResult::Retry(SelectorBatchSelectError::Select {
                    parties: (),
                    select: retry
                })),
                None
            ),
            Ok(RetryIndefResult::Indef(())) => {
                (Ok(RetryIndefResult::Indef(())), None)
            }
            Err(err) => (Err(err), None)
        }
    }

    fn retry_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &Msg,
        retry: Self::PushRetry
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<NullPullStreams<()>>
    ) {
        match retry {
            // We got a retry in the select phase; just restart the whole thing.
            SelectorBatchSelectError::Select { .. } => self.push(ctx, msg),
            // We got a retry once the stream was selected.
            SelectorBatchSelectError::Stream {
                selected,
                stream: retry,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .retry_push(ctx, msg, retry)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        // We succeeded.
                        Ok(RetryIndefResult::Success(batch_id)) => (
                            Ok(RetryIndefResult::Success(
                                StreamSelectorBatch {
                                    stream: selected,
                                    batch_id: batch_id
                                }
                            )),
                            None
                        ),
                        // We got a retry when selecting on the inner stream.
                        Ok(RetryIndefResult::Retry(retry)) => (
                            Ok(RetryIndefResult::Retry(
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            )),
                            None
                        ),
                        Ok(RetryIndefResult::Indef(parties)) => {
                            (Ok(RetryIndefResult::Indef(parties)), None)
                        }
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }

    fn complete_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &Msg,
        err: <Self::PushError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<NullPullStreams<()>>
    ) {
        match err {
            SelectorBatchSelectError::Stream {
                selected,
                stream: err,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .complete_push(ctx, msg, err)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        // We succeeded.
                        Ok(RetryIndefResult::Success(batch_id)) => (
                            Ok(RetryIndefResult::Success(
                                StreamSelectorBatch {
                                    stream: selected,
                                    batch_id: batch_id
                                }
                            )),
                            None
                        ),
                        // We got a retry when selecting on the inner stream.
                        Ok(RetryIndefResult::Retry(retry)) => (
                            Ok(RetryIndefResult::Retry(
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            )),
                            None
                        ),
                        Ok(RetryIndefResult::Indef(parties)) => {
                            (Ok(RetryIndefResult::Indef(parties)), None)
                        }
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }

    fn cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::PushError as RecoverableError>::Permanent
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        match err {
            // The stream couldn't be obtained, so we can't cancel.
            SelectorBatchError::Stream { .. } => Ok(RetryResult::Success(())),
            // The batch was never created.
            SelectorBatchError::Batch { batch } => match batch {
                // The batch was never created.
                SelectorBatchSelectError::Select { .. } => {
                    Ok(RetryResult::Success(()))
                }
                // This is the one case where we need to cancel.
                SelectorBatchSelectError::Stream {
                    selected,
                    stream: err,
                    ..
                } => {
                    let mut stream =
                        self.dense_id_stream(&selected).map_err(|err| {
                            SelectorBatchError::Stream { err: err }
                        })?;

                    Ok(stream
                        .cancel_push(ctx, err)
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        })?
                        .map_retry(|retry| SelectorBatchSelectError::Stream {
                            selected: selected,
                            stream: retry
                        }))
                }
            }
        }
    }

    fn retry_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::CancelPushRetry
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        match retry {
            // The batch was never created.
            SelectorBatchSelectError::Select { .. } => {
                Ok(RetryResult::Success(()))
            }
            // This is the one case where we need to cancel.
            SelectorBatchSelectError::Stream {
                selected,
                stream: retry,
                ..
            } => {
                let mut stream = self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })?;

                Ok(stream
                    .retry_cancel_push(ctx, retry)
                    .map_err(|err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: selected.clone(),
                            stream: err
                        }
                    })?
                    .map_retry(|retry| SelectorBatchSelectError::Stream {
                        selected: selected,
                        stream: retry
                    }))
            }
        }
    }

    fn complete_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::CancelPushError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        match err {
            // This is here as a placeholder; this type is
            // uninhabited, and Rust > 1.81 clippy generates an error
            // for this.
            SelectorBatchSelectError::Select { .. } => {
                panic!("Impossible case!")
            }
            // This is the one case where we need to cancel.
            SelectorBatchSelectError::Stream {
                selected,
                stream: err,
                ..
            } => {
                let mut stream = self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })?;

                Ok(stream
                    .complete_cancel_push(ctx, err)
                    .map_err(|err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: selected.clone(),
                            stream: err
                        }
                    })?
                    .map_retry(|retry| SelectorBatchSelectError::Stream {
                        selected: selected,
                        stream: retry
                    }))
            }
        }
    }
}

impl<Msg, Epochs, StreamID, Stream, Ctx> PushStreamSharedSingle<Msg, Ctx>
    for DispatchSelector<Epochs, StreamID, Stream, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    StreamID: Clone + Debug + Display + Eq + Hash,
    Stream: Clone + PushStream<Ctx> + PushStreamSharedSingle<Msg, Ctx>,
    Stream::PartyID: Debug
{
    type CancelPushError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            PartiesBatchError<
                Vec<Self::PartyID>,
                DispatchSelectorSelectError<StreamID>
            >,
            (),
            <Stream as PushStreamSharedSingle<Msg, Ctx>>::CancelPushError,
            Epochs::Item
        >
    >;
    type CancelPushRetry = SelectorBatchSelectError<
        SelectorStartRetry<Self::PartyID>,
        (),
        <Stream as PushStreamSharedSingle<Msg, Ctx>>::CancelPushRetry,
        Epochs::Item
    >;
    type PushError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            PartiesBatchError<
                Vec<Self::PartyID>,
                DispatchSelectorSelectError<StreamID>
            >,
            (),
            <Stream as PushStreamSharedSingle<Msg, Ctx>>::PushError,
            Epochs::Item
        >
    >;
    type PushRetry = SelectorBatchSelectError<
        SelectorStartRetry<Self::PartyID>,
        (),
        <Stream as PushStreamSharedSingle<Msg, Ctx>>::PushRetry,
        Epochs::Item
    >;

    fn push<'a, I>(
        &mut self,
        ctx: &mut Ctx,
        parties: I,
        msg: &Msg
    ) -> (
        Result<
            RetryIndefResult<
                Self::BatchID,
                Self::PushRetry,
                Parties<Self::IndefParties>
            >,
            Self::PushError
        >,
        Option<NullPullStreams<()>>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a {
        // Try to select a stream.
        match self.select_stream() {
            // We succeeded, now push frags on that stream.
            Ok(RetryIndefResult::Success((mut stream, id))) => {
                debug!(target: "dispatch-selector",
                       "selected substream {}",
                       id);

                // XXX this indicates a less than ideal API, we
                // should not be ignoring streams reported from the
                // next layer down.
                match stream.push(ctx, parties, msg).0.map_err(|err| {
                    SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: id.clone(),
                            stream: err
                        }
                    }
                }) {
                    // We succeeded.
                    Ok(RetryIndefResult::Success(batch_id)) => (
                        Ok(RetryIndefResult::Success(StreamSelectorBatch {
                            stream: id,
                            batch_id: batch_id
                        })),
                        None
                    ),
                    // We got a retry when selecting on the inner stream.
                    Ok(RetryIndefResult::Retry(retry)) => (
                        Ok(RetryIndefResult::Retry(
                            SelectorBatchSelectError::Stream {
                                selected: id,
                                stream: retry
                            }
                        )),
                        None
                    ),
                    Ok(RetryIndefResult::Indef(parties)) => {
                        (Ok(RetryIndefResult::Indef(parties)), None)
                    }
                    Err(err) => (Err(err), None)
                }
            }
            // We got a retry for selecting the stream.
            Ok(RetryIndefResult::Retry(retry)) => (
                Ok(RetryIndefResult::Retry(SelectorBatchSelectError::Select {
                    select: SelectorStartRetry {
                        when: retry,
                        parties: parties.cloned().collect()
                    },
                    parties: ()
                })),
                None
            ),
            Ok(RetryIndefResult::Indef(_)) => {
                (Ok(RetryIndefResult::Indef(Parties::All)), None)
            }
            Err(err) => (
                Err(SelectorBatchError::Batch {
                    batch: SelectorBatchSelectError::Select {
                        select: PartiesBatchError::new(
                            parties.cloned().collect(),
                            err
                        ),
                        parties: ()
                    }
                }),
                None
            )
        }
    }

    fn retry_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &Msg,
        retry: Self::PushRetry
    ) -> (
        Result<
            RetryIndefResult<
                Self::BatchID,
                Self::PushRetry,
                Parties<Self::IndefParties>
            >,
            Self::PushError
        >,
        Option<NullPullStreams<()>>
    ) {
        match retry {
            // We got a retry in the select phase; just restart the whole thing.
            SelectorBatchSelectError::Select {
                select: SelectorStartRetry { parties, .. },
                ..
            } => self.push(ctx, parties.iter(), msg),
            // We got a retry once the stream was selected.
            SelectorBatchSelectError::Stream {
                selected,
                stream: retry,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .retry_push(ctx, msg, retry)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        // We succeeded.
                        Ok(RetryIndefResult::Success(batch_id)) => (
                            Ok(RetryIndefResult::Success(
                                StreamSelectorBatch {
                                    stream: selected,
                                    batch_id: batch_id
                                }
                            )),
                            None
                        ),
                        // We got a retry when selecting on the inner stream.
                        Ok(RetryIndefResult::Retry(retry)) => (
                            Ok(RetryIndefResult::Retry(
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            )),
                            None
                        ),
                        Ok(RetryIndefResult::Indef(parties)) => {
                            (Ok(RetryIndefResult::Indef(parties)), None)
                        }
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }

    fn complete_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &Msg,
        err: <Self::PushError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<
                Self::BatchID,
                Self::PushRetry,
                Parties<Self::IndefParties>
            >,
            Self::PushError
        >,
        Option<NullPullStreams<()>>
    ) {
        match err {
            SelectorBatchSelectError::Select { select, .. } => {
                error!(target: "dispatch-selector",
                       "should never call complete_push with select error");

                self.push(ctx, select.take_parties().iter(), msg)
            }
            SelectorBatchSelectError::Stream {
                selected,
                stream: err,
                ..
            } => {
                trace!(target: "dispatch-selector",
                       "selected stream was {}",
                       selected);

                match self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })
                {
                    Ok(mut stream) => match stream
                        .complete_push(ctx, msg, err)
                        .0
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        }) {
                        // We succeeded.
                        Ok(RetryIndefResult::Success(batch_id)) => (
                            Ok(RetryIndefResult::Success(
                                StreamSelectorBatch {
                                    stream: selected,
                                    batch_id: batch_id
                                }
                            )),
                            None
                        ),
                        // We got a retry when selecting on the inner stream.
                        Ok(RetryIndefResult::Retry(retry)) => (
                            Ok(RetryIndefResult::Retry(
                                SelectorBatchSelectError::Stream {
                                    selected: selected,
                                    stream: retry
                                }
                            )),
                            None
                        ),
                        Ok(RetryIndefResult::Indef(parties)) => {
                            (Ok(RetryIndefResult::Indef(parties)), None)
                        }
                        Err(err) => (Err(err), None)
                    },
                    Err(err) => (Err(err), None)
                }
            }
        }
    }

    fn cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::PushError as RecoverableError>::Permanent
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        match err {
            // The stream couldn't be obtained, so we can't cancel.
            SelectorBatchError::Stream { .. } => Ok(RetryResult::Success(())),
            // The batch was never created.
            SelectorBatchError::Batch { batch } => match batch {
                // The batch was never created.
                SelectorBatchSelectError::Select { .. } => {
                    Ok(RetryResult::Success(()))
                }
                // This is the one case where we need to cancel.
                SelectorBatchSelectError::Stream {
                    selected,
                    stream: err,
                    ..
                } => {
                    let mut stream =
                        self.dense_id_stream(&selected).map_err(|err| {
                            SelectorBatchError::Stream { err: err }
                        })?;

                    Ok(stream
                        .cancel_push(ctx, err)
                        .map_err(|err| SelectorBatchError::Batch {
                            batch: SelectorBatchSelectError::Stream {
                                selected: selected.clone(),
                                stream: err
                            }
                        })?
                        .map_retry(|retry| SelectorBatchSelectError::Stream {
                            selected: selected,
                            stream: retry
                        }))
                }
            }
        }
    }

    fn retry_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::CancelPushRetry
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        match retry {
            // The batch was never created.
            SelectorBatchSelectError::Select { .. } => {
                Ok(RetryResult::Success(()))
            }
            // This is the one case where we need to cancel.
            SelectorBatchSelectError::Stream {
                selected,
                stream: retry,
                ..
            } => {
                let mut stream = self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })?;

                Ok(stream
                    .retry_cancel_push(ctx, retry)
                    .map_err(|err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: selected.clone(),
                            stream: err
                        }
                    })?
                    .map_retry(|retry| SelectorBatchSelectError::Stream {
                        selected: selected,
                        stream: retry
                    }))
            }
        }
    }

    fn complete_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::CancelPushError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        match err {
            // The batch was never created.
            SelectorBatchSelectError::Select { .. } => {
                Ok(RetryResult::Success(()))
            }
            // This is the one case where we need to cancel.
            SelectorBatchSelectError::Stream {
                selected,
                stream: err,
                ..
            } => {
                let mut stream = self
                    .dense_id_stream(&selected)
                    .map_err(|err| SelectorBatchError::Stream { err: err })?;

                Ok(stream
                    .complete_cancel_push(ctx, err)
                    .map_err(|err| SelectorBatchError::Batch {
                        batch: SelectorBatchSelectError::Stream {
                            selected: selected.clone(),
                            stream: err
                        }
                    })?
                    .map_retry(|retry| SelectorBatchSelectError::Stream {
                        selected: selected,
                        stream: retry
                    }))
            }
        }
    }
}

impl<Epochs> Display for DispatchSelectorCreateError<Epochs>
where
    Epochs: Display
{
    fn fmt(
        &self,
        f: &mut Formatter<'_>
    ) -> Result<(), Error> {
        match self {
            DispatchSelectorCreateError::Refresh { err } => {
                write!(f, "{}", err)
            }
            DispatchSelectorCreateError::Epochs { err } => err.fmt(f)
        }
    }
}

impl<Item> Display for DispatchSelectorSelectError<Item>
where
    Item: Display
{
    fn fmt(
        &self,
        f: &mut Formatter<'_>
    ) -> Result<(), Error> {
        match self {
            DispatchSelectorSelectError::Select { err } => write!(f, "{}", err),
            DispatchSelectorSelectError::Report { err } => err.fmt(f),
            DispatchSelectorSelectError::MutexPoison => {
                write!(f, "mutex poisoned")
            }
        }
    }
}

impl<Report, StreamID> Display for DispatchSelectorReportError<Report, StreamID>
where
    Report: Display,
    StreamID: Display
{
    fn fmt(
        &self,
        f: &mut Formatter<'_>
    ) -> Result<(), Error> {
        match self {
            DispatchSelectorReportError::Report { err } => err.fmt(f),
            DispatchSelectorReportError::Refresh { err } => err.fmt(f),
            DispatchSelectorReportError::MutexPoison => {
                write!(f, "mutex poisoned")
            }
        }
    }
}

impl<StreamID> Display for DispatchSelectorRefreshError<StreamID>
where
    StreamID: Display
{
    fn fmt(
        &self,
        f: &mut Formatter<'_>
    ) -> Result<(), Error> {
        match self {
            DispatchSelectorRefreshError::Refresh { err } => {
                write!(f, "{}", err)
            }
            DispatchSelectorRefreshError::BadID { id } => {
                write!(f, "bad ID {} in new assignment", id)
            }
        }
    }
}
