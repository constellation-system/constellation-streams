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

//! Core trait API for streams.
//!
//! This module defines the core traits for the streams API.  Streams
//! is inspired by the "reactive streams" abstraction found in
//! functional programming languages; however, this API differs from
//! reactive streams in that it is designed primariry for network
//! communication, and it treats batching as the fundamental
//! abstraction at the cost of additional (necessary) complexity.
//!
//! Streams are composable objects that generate or consume message
//! objects of arbitrary type.  The idea behind streams is to use the
//! different stream combinators to construct a stream that satisfies
//! the needs of the particular application.  There are two parallel
//! but interrelated trait hierarchies in the streams API: the "push"
//! side and the "pull" side.  The "push" side deals with sending
//! messages, and is the more complex of the two.  The "pull" side
//! deals with receiving messages.
//!
//! *This API will likely be subject to future refactoring.*
//!
//! # Pull API
//!
//! The foundational trait in the "pull" API is [`PullStream`].  This
//! trait provides a [`pull`](PullStream::pull) function for obtaining
//! messages.
//!
//! ## Obtaining [`PullStream`]s
//!
//! Instances of [`PullStream`] are obtained in one of two ways:
//!
//! - They can be obtained from the
//!   [`ChannelsListen::listen`](crate::channels::ChannelsListen::listen)
//!   function.
//!
//! - They can be created as a byproduct of the
//!   [`PushStreamPrivate::select`] or [`PushStreamShared::select`]
//!   functions.
//!
//! # Push API
//!
//! The core of the push API centers around generating, populating,
//! and completing batches of messages.  This API is designed so that
//! an implementation that does not do batching at all (such as
//! [`DatagramCodecStream`](crate::codec::DatagramCodecStream)) incurs
//! no additional overhead from the batching API.
//!
//! Additionally, a second, smaller API exists for sending fragments.
//! This is used by
//! [`LargeObjProto`](crate::large_obj::LargeObjProto).
//!
//! ## Batching API
//!
//! The following is an overview of the trait hierarchy:
//!
//! - The [`PushStream`] trait serves as the base of the trait
//!   hierarchy.  It provides functionality for finishing and cancelling
//!   batches.
//!
//! - The [`PushStreamAdd`] trait provides functionality for adding
//!   messages to a batch.
//!
//! - Functionality for creating batches is divided into two
//!   sub-hierarchies, depending on whether the stream has multiple
//!   parties (shared) or not (private):
//!
//!   - The [`PushStreamPrivate`]/[`PushStreamShared`] traits provide
//!     functionality for creating batches.  [`PushStreamShared`]
//!     differs from [`PushStreamPrivate`] in that it requires a set
//!     of parties to start a batch.
//!
//!   - The [`PushStreamPrivateSingle`]/[`PushStreamSharedSingle`]
//!     traits provide single-message pushing as a derived form.
//!
//! ## Fragment API
//!
//! The fragment API is designed to work with
//! [`LargeObjProto`](crate::large_obj::LargeObjProto)'s [`Frags`]
//! trait in order to select and send message fragments.  It is
//! designed around providing a [`Frags`] instance to streams, which
//! then select which fragments to send.  There are two traits in this
//! hierarchy, which have essentially the same interface:
//!
//! - The [`LargeObjStream`] provides functionality for selecting
//!   fragments for an already existing transfer.
//!
//! - The [`LargeObjOfferStream`] provides functionality for selecting
//!   fragments for starting a new transfer.

use std::cell::RefCell;
use std::cmp::Ordering;
use std::fmt::Debug;
use std::fmt::Display;
use std::fmt::Error;
use std::fmt::Formatter;
use std::hash::Hash;
use std::iter::Empty;
use std::iter::IntoIterator;
use std::iter::empty;
use std::marker::PhantomData;
use std::rc::Rc;
use std::time::Instant;

use bitvec::bitvec;
use bitvec::vec::BitVec;
use constellation_auth::authn::BasicAuthNed;
use constellation_common::error::ErrorScope;
use constellation_common::error::RecoverableError;
use constellation_common::error::ScopedError;
use constellation_common::hashid::HashID;
use constellation_common::retry::RetryIndefResult;
use constellation_common::retry::RetryResult;
use constellation_common::retry::RetryWhen;
use log::debug;
use log::error;
use log::trace;
use log::warn;

use crate::channels::ChannelsShutdown;
use crate::config::BatchSlotsConfig;
use crate::error::ErrorReportInfo;
use crate::frags::Frags;
use crate::large_obj::LargeObjID;

#[doc(hidden)]
pub mod test;

/// Core trait for "pull" streams.
///
/// These are streams that operate as "listeners", and will wait on
/// incoming messages.
///
/// # Type Parameters
///
/// - `T`: Type of messages.
pub trait PullStream<T> {
    /// Type of errors that can occur in a [`pull`](PullStream::pull)
    /// operation.
    type PullError: Debug + Display + ScopedError;

    /// Receive an incoming message.
    fn pull(&mut self) -> Result<T, Self::PullError>;
}

/// Trait for types that can accept a new stream directly.
///
/// This is primarily intended to allow the push-side and the
/// pull-side to report streams to one another.
///
/// # Type Parameters
///
/// - `Party`: Type of counterparty IDs (this can be `()` if not
///   applicable).
///
/// - `ID`: Type of substream IDs.
///
/// - `Stream`: Type of reported stream.
pub trait StreamReporter<Party, ID, Stream>
where
    ID: Clone + Debug + Display + Eq + Hash {
    /// Type of errors that can happen reporting a stream.
    type ReportStreamError: Debug + Display + ScopedError;

    /// Report a new stream for a counterparty address.
    ///
    /// If a stream already existed for this counterparty, `Some` will
    /// be returned with that stream, and the caller should insert
    /// that stream into its own data structures in place of the
    /// argument stream.  If `None` is returned, then the argument
    /// stream was accepted.
    ///
    /// # Parameters
    ///
    /// - `party`: Counterparty ID for the new stream.
    ///
    /// - `id`: The substream ID for the new stream.
    ///
    /// - `stream`: The new stream.
    fn report_stream(
        &mut self,
        party: &Party,
        id: ID,
        stream: Stream
    ) -> Result<Option<Stream>, Self::ReportStreamError>;
}

/// Trait for refreshing streams.
///
/// This trait primarily exists for
/// [`StreamSelector`](crate::select::StreamSelector), which must
/// periodically refresh the name resolution for its substreams (in
/// concrete terms, reacquire DNS names).  Other implementations of
/// this will be passthrough or no-op implementations.
pub trait StreamRefresh<Ctx> {
    /// Type of retry information for
    /// [`refresh`](StreamRefresh::refresh.)
    type RefreshRetry: RetryWhen + Clone + Debug;
    /// Type of errors that can occur in
    /// [`refresh`](StreamRefresh::refresh.)
    type RefreshError: RecoverableError + Debug;

    /// Perform any periodic refresh that needs to be done for this
    /// stream.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    fn refresh(
        &mut self,
        ctx: &mut Ctx
    ) -> Result<
        RetryResult<Option<Instant>, Self::RefreshRetry>,
        Self::RefreshError
    >;

    /// Retry a call to [`refresh`](StreamRefresh::refresh).
    ///
    /// This allows a call to [`refresh`](StreamRefresh::refresh) that
    /// had returned a [`Retry`](RetryResult::Retry) to be retried in
    /// an implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `retry`: The retry information.
    fn retry_refresh(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::RefreshRetry
    ) -> Result<
        RetryResult<Option<Instant>, Self::RefreshRetry>,
        Self::RefreshError
    >;

    /// Complete a call to [`refresh`](StreamRefresh::refresh) that
    /// failed with a recoverable error.
    ///
    /// This allows a call to [`refresh`](StreamRefresh::refresh) that
    /// had returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `errs`: The completable error.
    fn complete_refresh(
        &mut self,
        ctx: &mut Ctx,
        errs: <Self::RefreshError as RecoverableError>::Completable
    ) -> Result<
        RetryResult<Option<Instant>, Self::RefreshRetry>,
        Self::RefreshError
    >;
}

/// Trait for shutting down a stream.
pub trait StreamShutdown<Chans, ID, Ctx>
where
    Chans: ChannelsShutdown<Ctx> {
    /// Attempt to shut down this stream.
    ///
    /// This will destroy the stream and return it or its substreams
    /// to the [`Channels`](crate::channels::Channels) insatnce that
    /// created them.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `chans`: The [`Channels`](crate::channels::Channels)
    ///   instance used to create this stream, or its substreams.
    ///
    /// # Return Value
    ///
    /// On success, returns a tuple consisting of the following:
    ///
    /// 1. A set of [`Param`](crate::channels::Channels::Param)s, if
    ///    there are any.
    ///
    /// 1. The time at which
    ///   [`shutdown_listen`](crate::channels::ChannelsShutdown::shutdown_listen)
    ///   should be called on `chans` next.
    fn shutdown_stream(
        self,
        ctx: &mut Ctx,
        chans: &mut Chans
    ) -> Result<
        RetryResult<
            (Option<Vec<Chans::Param>>, Option<Instant>),
            Vec<StreamRetry<ID, Chans::StreamShutdownRetry>>
        >,
        Chans::StreamShutdownError
    >;
}

/// Basic interface for a push stream.
///
/// Push streams support an interface where messages are supplied by a
/// producer, and the consumer is assumed to be continuously receiving.
///
/// Batching is the foundational abstraction for push streams.  The
/// basic functionality is implemented in terms of batching, and
/// sending of single messages is then implemented as a derived form.
/// Thus, the functionality in this trait is concerned with creating,
/// finishing, and canceling batches.  It is expected that any type
/// implementing this trait will also implement [`PushStreamAdd`], which
/// provides the functionality for adding messages to a batch.
///
/// # Atomicity
///
/// `PushStream` and its sub-traits *do not* in general guarantee
/// atomic semantics regarding the sending of messages.  As these
/// traits represent an abstraction for low-level communications, it
/// is not generally possible to make such a guarantee.  As such, this
/// interface *does not* make guarantees about the existence of a
/// single, discrete point in time where the transmission of messages
/// along some underlying channel can be said to occur (i.e. a
/// linearization point).
pub trait PushStream<Ctx> {
    /// ID for batches.
    type BatchID: Clone + Debug;
    /// Type of errors that can occur when canceling a batch.
    type CancelBatchError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for canceling a
    /// new batch.
    type CancelBatchRetry: RetryWhen + Clone + Debug;
    /// Type of errors that can occur when sending a batch.
    type FinishBatchError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for finishing a
    /// new batch.
    type FinishBatchRetry: RetryWhen + Clone + Debug;
    /// Type of stream flags used in [`add`](PushStreamAdd::add) and
    /// other functions.
    ///
    /// This is used to prevent certain operations from being done
    /// multiple times on the same stream, if it exists as a
    /// substream through multiple paths.
    type StreamFlags: Default;
    /// Type of error that can occur when reporting failures.
    type ReportError: Debug + Display;

    /// Create an empty [`StreamFlags`](PushStream::StreamFlags).
    #[inline]
    fn empty_flags(&self) -> Self::StreamFlags {
        Self::StreamFlags::default()
    }

    /// Create an empty [`StreamFlags`](PushStream::StreamFlags).
    fn empty_flags_with_capacity(
        #[allow(unused_variables)] size: usize
    ) -> Self::StreamFlags {
        Self::StreamFlags::default()
    }

    /// Finish a batch, and guarantee that all of its messages have
    /// been sent.
    ///
    /// Note that streams are do not in general guarantee atomic
    /// semantics.  Depending on the underlying stream, the messages
    /// comprising the batch may have already been sent before this
    /// function is called.
    ///
    /// # Parameters
    ///
    /// - `ctx`: Context to use.
    ///
    /// - `flags`: A [`StreamFlags`](PushStream::StreamFlags) to use to avoid
    ///   finishing a substream multiple times.
    ///
    /// - `batch`: ID of the batch to finish.
    fn finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>;

    /// Retry a previous call to
    /// [`finish_batch`](PushStream::finish_batch).
    ///
    /// This allows a call to
    /// [`finish_batch`](PushStream::finish_batch) that had returned a
    /// [`Retry`](RetryResult::Retry) to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: Context to use.
    ///
    /// - `flags`: A [`StreamFlags`](PushStream::StreamFlags) to use to avoid
    ///   finishing a substream multiple times.
    ///
    /// - `batch`: ID of the batch to finish.
    ///
    /// - `retry`: Retry value from a previous
    ///   [`finish_batch`](PushStream::finish_batch).
    fn retry_finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        retry: Self::FinishBatchRetry
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>;

    /// Retry a previously-failed call to
    /// [`finish_batch`](PushStream::finish_batch).
    ///
    /// This allows a call to
    /// [`finish_batch`](PushStream::finish_batch) that had returned a
    /// recoverable error to be retried in an implementation-agnostic
    /// manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: Context to use.
    ///
    /// - `flags`: A [`StreamFlags`](PushStream::StreamFlags) to use to avoid
    ///   finishing a substream multiple times.
    ///
    /// - `batch`: ID of the batch to finish.
    ///
    /// - `err`: Completable error returned by a previous call to
    ///   [`finish_batch`](PushStream::finish_batch).
    fn complete_finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        err: <Self::FinishBatchError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>;

    /// Cancel a pending batch and release any resources allocated to
    /// it.
    ///
    /// This function *does not* make any guarantees that any of the
    /// messages previously added to the batch have not been sent.
    /// Streams are do not in general guarantee atomic semantics.
    /// Depending on the underlying stream, the messages comprising
    /// the batch may have already been sent before this function is
    /// called.
    ///
    /// # Parameters
    ///
    /// - `ctx`: Context to use.
    ///
    /// - `flags`: A [`StreamFlags`](PushStream::StreamFlags) to use to avoid
    ///   canceling a substream multiple times.
    ///
    /// - `batch`: ID of the batch to finish.
    fn cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>;

    /// Retry a previous call to [`cancel_batch`](PushStream::cancel_batch).
    ///
    /// This allows a call to
    /// [`cancel_batch`](PushStream::cancel_batch) that had returned a
    /// [`Retry`](RetryResult::Retry) to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: Context to use.
    ///
    /// - `flags`: A [`StreamFlags`](PushStream::StreamFlags) to use to avoid
    ///   canceling a substream multiple times.
    ///
    /// - `batch`: ID of the batch to finish.
    ///
    /// - `retry`: Retry value from a previous
    ///   [`cancel_batch`](PushStream::cancel_batch).
    fn retry_cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        retry: Self::CancelBatchRetry
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>;

    /// Retry a previously-failed call to
    /// [`cancel_batch`](PushStream::cancel_batch).
    ///
    /// This allows a call to
    /// [`cancel_batch`](PushStream::cancel_batch) that had returned a
    /// recoverable error to be retried in an implementation-agnostic
    /// manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: Context to use.
    ///
    /// - `flags`: A [`StreamFlags`](PushStream::StreamFlags) to use to avoid
    ///   canceling a substream multiple times.
    ///
    /// - `batch`: ID of the batch to finish.
    ///
    /// - `err`: Completable error returned by a previous call to
    ///   [`cancel_batch`](PushStream::cancel_batch).
    fn complete_cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        err: <Self::CancelBatchError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>;

    /// Cancel all pending batches.
    ///
    /// This represents a "best-effort" to cancel all pending batches
    /// and clear out all resources allocated to them.
    fn cancel_batches(&mut self);

    /// Report a failure.
    ///
    /// This will report a failure back given a batch ID.  If only an
    /// error is available, use the [`PushStreamReportError`] instance
    /// instead.
    ///
    /// # Parameters
    ///
    /// - `batch`: ID of the batch for which to report a failure.
    fn report_failure(
        &mut self,
        batch: &Self::BatchID
    ) -> Result<(), Self::ReportError>;
}

/// Report an error on a stream.
///
/// This is used to propagate errors back up to a scheduling or
/// selection mechanism, usually
/// [`StreamSelector`](crate::select::StreamSelector).
pub trait PushStreamReportError<Error> {
    /// Type of errors that can occur reporting the original error.
    type ReportError: Debug + Display;

    /// Report an error that occurred during some stream operation.
    ///
    /// # Parameters
    ///
    /// - `error`: Error to report.
    fn report_error(
        &mut self,
        error: &Error
    ) -> Result<(), Self::ReportError>;
}

/// Report an error on a stream, with a known associated batch.
///
/// This is generally used to report errors associated with compound
/// batches and streams, meaning, those that are composed of multilpe
/// independent substreams and therefore whose batches are composed
/// of multiple different batches on each stream.
///
/// In such cases, it is necessary to have both the error and the
/// batch, as batches may not include every substream, and errors may
/// have only occurred on a subset of streams.
///
/// An example of a case where this should be used is found in
/// [`ErrorSet`](crate::error::ErrorSet) and
/// [`CompoundBatchError`](crate::error::CompoundBatchError), both of
/// which are associated with
/// [`StreamMulticaster`](crate::multicast::StreamMulticaster).
pub trait PushStreamReportBatchError<Error, Batch> {
    /// Type of errors that can occur reporting the original error.
    type ReportBatchError: Debug + Display;

    /// Report an error that occurred during some stream operation.
    ///
    /// # Parameters
    ///
    /// - `batch`: The batch for which the error occurred.
    ///
    /// - `error`: Error to report.
    fn report_error_with_batch(
        &mut self,
        batch: &Batch,
        error: &Error
    ) -> Result<(), Self::ReportBatchError>;
}

/// Trait for adding messages to a batch in a [`PushStream`].
///
/// This trait provides the functions for adding messages to batches
/// created by the [`PushStreamShared`]/[`PushStreamPrivate`]
/// functionality.
///
/// # Atomicity
///
/// [`PushStream`] and its sub-traits *do not* in general guarantee
/// atomic semantics regarding the sending of messages.  As these
/// traits represent an abstraction for low-level communications, it
/// is not generally possible to make such a guarantee.  As such, this
/// interface *does not* make guarantees about the existence of a
/// single, discrete point in time where the transmission of messages
/// along some underlying channel can be said to occur (i.e. a
/// linearization point).
///
/// Regarding this trait, the actual transmission of messages along
/// the underlying channel can happen at *any point* after the message
/// is added to the batch.  It is *not* the case that transmission can
///  happen only when [`finish_batch`](PushStream::finish_batch) is
///  called successfully.
///
/// # Type Parameters
///
/// - `T`: Type of messages.
///
/// - `Ctx`: Type of contexts.
pub trait PushStreamAdd<T, Ctx>: PushStream<Ctx> {
    /// Type of errors that can occur when adding a message to a batch.
    type AddError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for adding a
    /// message to a batch.
    type AddRetry: RetryWhen + Clone + Debug;

    /// Add a message to a pending batch.
    ///
    /// This will cause the message to be transmitted along the
    /// underlying channel at some point after this function is
    /// called.  The only guarantee made about the timing of the
    /// message transmission is that it will occur no later than a
    /// successful call to [`finish_batch`](PushStream::finish_batch) on
    /// the same batch.
    ///
    /// There is *no* general guarantee that the transmission will be
    /// delayed, or will occur atomically with the transmission of any
    /// other message.  It is semantically valid for an implementation
    /// to immediately send a message when this function is called.
    ///
    /// # Parameters
    ///
    /// - `ctx`: Context to use.
    ///
    /// - `flags`: A [`StreamFlags`](PushStream::StreamFlags) to use to avoid
    ///   finishing a substream multiple times.
    ///
    /// - `msg`: Message to add.
    ///
    /// - `batch`: ID of the batch to finish.
    fn add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &T,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError>;

    /// Retry a previous call to [`add`](PushStreamAdd::add).
    ///
    /// This allows a call to [`add`](PushStreamAdd::add) that had
    /// returned a [`Retry`](RetryResult::Retry) to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: Context to use.
    ///
    /// - `flags`: A [`StreamFlags`](PushStream::StreamFlags) to use to avoid
    ///   finishing a substream multiple times.
    ///
    /// - `msg`: Message to add.
    ///
    /// - `batch`: ID of the batch to finish.
    ///
    /// - `retry`: Retry value from a previous [`add`](PushStreamAdd::add).
    fn retry_add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &T,
        batch: &Self::BatchID,
        retry: Self::AddRetry
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError>;

    /// Retry a previously-failed call to [`add`](PushStreamAdd::add).
    ///
    /// This allows a call to [`add`](PushStreamAdd::add) that had
    /// returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: Context to use.
    ///
    /// - `flags`: A [`StreamFlags`](PushStream::StreamFlags) to use to avoid
    ///   finishing a substream multiple times.
    ///
    /// - `msg`: Message to add.
    ///
    /// - `batch`: ID of the batch to finish.
    ///
    /// - `err`: Completable error returned by a previous call to
    ///   [`add`](PushStreamAdd::add).
    fn complete_add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &T,
        batch: &Self::BatchID,
        err: <Self::AddError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError>;
}

/// Trait for defining the type of counterparty IDs.
pub trait PushStreamPartyID {
    /// Type of party IDs.
    ///
    /// This should typically be a wrapper around a dense integer value.
    type PartyID: Clone + Eq + Hash + Ord;
}

/// Trait for obtaining the list of parties associated with a
/// [`PushStreamShared`] instance.
pub trait PushStreamParties: PushStreamPartyID {
    /// [`Iterator`] for parties.
    type PartiesIter: Iterator<Item = (Self::PartyID, Self::PartyInfo)>;
    /// Detailed information about a party.
    type PartyInfo;
    /// Error that can occur obtaining parties.
    type PartiesError: Debug + Display + ScopedError;

    /// Get an [`Iterator`] for all parties and their dense IDs.
    fn parties(&self) -> Result<Self::PartiesIter, Self::PartiesError>;
}

/// Trait for defining the type of [`Iterator`]s over generated
/// [`PullStream`]s.
///
/// This exists to be a supertrait of [`PushStreamShared`], which does
/// not depend on the type of contexts.
pub trait PullStreamsOutput {
    /// Type of [`Iterator`]s over generated [`PullStream`]s.
    type PullStreams: IntoIterator;
}

/// Trait for creating batches on multi-counterparty streams.
///
/// This trait provides the functionality for selecting substreams and
/// creating a batch.  The preferred method for this for most
/// applications is to use
/// [`start_batch`](PushStreamShared::start_batch), which performs
/// both in a single call.  This can also be done separately via the
/// [`select`](PushStreamShared::select) and
/// [`create_batch`](PushStreamShared::create_batch) functions.
///
/// # Type Parameters
///
/// - `Ctx`: Type of contexts.
pub trait PushStreamShared<Ctx>:
    PushStream<Ctx> + PushStreamPartyID + PullStreamsOutput {
    /// Type of errors that can occur when selecting streams for a new
    /// batch.
    type SelectError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for selecting
    /// streams for a new batch.
    type SelectRetry: RetryWhen + Clone + Debug;
    /// Type of errors that can occur when creating a new batch.
    type CreateBatchError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for creating a new batch.
    type CreateBatchRetry: RetryWhen + Clone + Debug;
    /// Type of errors that can occur when creating a new batch.
    type StartBatchError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for creating a new batch.
    type StartBatchRetry: RetryWhen + Clone + Debug;
    /// Type of information given by a [`RetryResult`] for aborting a
    /// batch creation.
    type AbortBatchRetry: RetryWhen + Clone + Debug;
    /// Type of selection cache used in
    /// [`select`](PushStreamShared::select).
    type Selections: Clone + Default;
    /// Type of batch cache used in
    /// [`start_batch`](PushStreamShared::start_batch).
    type StartBatchStreamBatches: Clone + Default;
    /// [`Iterator`] for parties.
    type BatchPartiesIter: Iterator<Item = Self::PartyID>;
    /// Errors that can occur getting parties for a batch.
    type BatchPartiesError: Debug + Display + ScopedError;
    /// Type of party selections saved in an indefinite retry.
    type IndefParties: IntoIterator<Item = Self::PartyID>;

    /// Create an empty
    /// [`Selections`](PushStreamShared::Selections).
    #[inline]
    fn empty_selections(&self) -> Self::Selections {
        Self::Selections::default()
    }

    /// Create an empty
    /// [`Selections`](PushStreamShared::Selections) with a size hint.
    fn empty_selections_with_capacity(
        #[allow(unused_variables)] size: usize
    ) -> Self::Selections {
        Self::Selections::default()
    }

    /// Create an empty
    /// [`StartBatchStreamBatches`](PushStreamShared::StartBatchStreamBatches).
    #[inline]
    fn empty_batches(&self) -> Self::StartBatchStreamBatches {
        Self::StartBatchStreamBatches::default()
    }

    /// Create an empty
    /// [`StartBatchStreamBatches`](PushStreamShared::StartBatchStreamBatches).
    fn empty_batches_with_capacity(
        #[allow(unused_variables)] size: usize
    ) -> Self::StartBatchStreamBatches {
        Self::StartBatchStreamBatches::default()
    }

    /// Get the parties associated with a batch.
    ///
    /// # Parameters
    ///
    /// - `batch_id`: Batch for which to get parties.
    fn batch_parties(
        &self,
        batch_id: &Self::BatchID
    ) -> Result<Self::BatchPartiesIter, Self::BatchPartiesError>;

    /// Select streams for a new batch.
    ///
    /// This will do any stream selection, and will record decisions
    /// in `selections`.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `selections`:
    ///   [`Selections`](PushStreamShared::Selections) into which to
    ///   save selections.
    ///
    /// - `parties`: [`Iterator`] of parties to for which to do
    ///   selection.
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing a
    ///    set of counterparty IDs that are part of the batch on
    ///    success.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a;

    /// Retry a previous call to [`select`](PushStreamShared::select).
    ///
    /// This allows a call to [`select`](PushStreamShared::select)
    /// that had returned a [`Retry`](RetryResult::Retry) to be
    /// retried in an implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `selections`:
    ///   [`Selections`](PushStreamShared::Selections) into which to
    ///   save selections.
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`select`](PushStreamShared::select).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing a
    ///    set of counterparty IDs that are part of the batch on
    ///    success.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    );

    /// Retry a previously-failed call to
    /// [`select`](PushStreamShared::select).
    ///
    /// This allows a call to `select` that had returned a recoverable
    /// error to be retried in an implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `selections`:
    ///   [`Selections`](PushStreamShared::Selections) into which to
    ///   save selections.
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`select`](PushStreamShared::select).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing a
    ///    set of counterparty IDs that are part of the batch on
    ///    success.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    );

    /// Create a new batch.
    ///
    /// This creates a new batch, referenced by a
    /// [`BatchID`](PushStream::BatchID).  This is not meant to be
    /// used directly in most cases;
    /// [`start_batch`](PushStreamShared::start_batch) should be used
    /// instead.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `batches`:
    ///   [`StartBatchStreamBatches`](PushStreamShared::StartBatchStreamBatches)
    ///   into which to record batch IDs.
    ///
    /// - `selections`: [`Selections`](PushStreamShared::Selections)
    ///   populated by a previous call to
    ///   [`select`](PushStreamShared::select).
    fn create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    >;

    /// Retry a previous call to
    /// [`create_batch`](PushStreamShared::create_batch).
    ///
    /// This allows a call to
    /// [`create_batch`](PushStreamShared::create_batch) that had
    /// returned a [`Retry`](RetryResult::Retry) to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `batches`:
    ///   [`StartBatchStreamBatches`](PushStreamShared::StartBatchStreamBatches)
    ///   into which to record batch IDs.
    ///
    /// - `selections`: [`Selections`](PushStreamShared::Selections)
    ///   populated by a previous call to
    ///   [`select`](PushStreamShared::select).
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`create_batch`](PushStreamShared::create_batch).
    fn retry_create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections,
        retry: Self::CreateBatchRetry
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    >;

    /// Retry a previously-failed call to
    /// [`create_batch`](PushStreamShared::create_batch).
    ///
    /// This allows a call to
    /// [`create_batch`](PushStreamShared::create_batch) that had
    /// returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `batches`:
    ///   [`StartBatchStreamBatches`](PushStreamShared::StartBatchStreamBatches)
    ///   into which to record batch IDs.
    ///
    /// - `selections`: [`Selections`](PushStreamShared::Selections)
    ///   populated by a previous call to
    ///   [`create_batch`](PushStreamShared::create_batch).
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`create_batch`](PushStreamShared::create_batch).
    fn complete_create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections,
        err: <Self::CreateBatchError as RecoverableError>::Completable
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    >;

    /// Start a new batch.
    ///
    /// This creates a new batch, referenced by a
    /// [`BatchID`](PushStream::BatchID), to which messages can be added
    /// using functionality in [`PushStreamAdd`].
    ///
    /// Depending on the implementation, this may allocate resources
    /// on the underlying stream that will need to be freed using
    /// [`finish_batch`](PushStream::finish_batch) or
    /// [`cancel_batch`](PushStream::cancel_batch).
    ///
    /// # Type Parameters
    ///
    /// - `I`: Type of [`Iterator`]s of
    ///   [`PartyID`](PushStreamPartyID::PartyID)s.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `parties`: [`Iterator`] of
    ///   [`PartyID`](PushStreamPartyID::PartyID)s for which to create
    ///   the batch.
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing the
    ///    batch ID of the new batch.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a;

    /// Retry a previous call to
    /// [`start_batch`](PushStreamShared::start_batch).
    ///
    /// This allows a call to
    /// [`start_batch`](PushStreamShared::start_batch) that had
    /// returned a [`Retry`](RetryResult::Retry) to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`start_batch`](PushStreamShared::start_batch).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing the
    ///    batch ID of the new batch.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    );

    /// Retry a previously-failed call to
    /// [`start_batch`](PushStreamShared::start_batch).
    ///
    /// This allows a call to
    /// [`start_batch`](PushStreamShared::start_batch) that had
    /// returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`start_batch`](PushStreamShared::start_batch).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing the
    ///    batch ID of the new batch.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    );

    /// Abort a previously-failed call to
    /// [`start_batch`](PushStreamShared::start_batch).
    ///
    /// This will release any resources that were allocated in the
    /// call to [`start_batch`](PushStreamShared::start_batch).
    ///
    /// In order to avoid an endless cycle, this represents a
    /// "best-effort", and will not return an error.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `flags`: The [`StreamFlags`](PushStream::StreamFlags) used
    ///   to prevent a batch from being aborted multiple times on the
    ///   same stream..
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`start_batch`](PushStreamShared::start_batch).
    fn abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        err: <Self::StartBatchError as RecoverableError>::Permanent
    ) -> RetryResult<(), Self::AbortBatchRetry>;

    /// Retry a previous call to
    /// [`abort_start_batch`](PushStreamShared::abort_start_batch).
    ///
    /// This allows a call to
    /// [`abort_start_batch`](PushStreamShared::abort_start_batch)
    /// that had returned a [`Retry`](RetryResult::Retry) to be
    /// retried in an implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `flags`: The [`StreamFlags`](PushStream::StreamFlags) used
    ///   to prevent a batch from being aborted multiple times on the
    ///   same stream..
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`abort_start_batch`](PushStreamShared::abort_start_batch).
    fn retry_abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        retry: Self::AbortBatchRetry
    ) -> RetryResult<(), Self::AbortBatchRetry>;
}

/// Trait for creating batches on single-counterparty streams.
///
/// This trait provides the functionality for selecting substreams and
/// creating a batch.  The preferred method for this for most
/// applications is to use
/// [`start_batch`](PushStreamPrivate::start_batch), which performs
/// both in a single call.  This can also be done separately via the
/// [`select`](PushStreamPrivate::select) and
/// [`create_batch`](PushStreamPrivate::create_batch) functions.
///
/// # Type Parameters
///
/// - `Ctx`: Type of contexts.
pub trait PushStreamPrivate<Ctx>: PushStream<Ctx> + PullStreamsOutput {
    /// Type of errors that can occur when selecting streams for a new
    /// batch.
    type SelectError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for selecting
    /// streams for a new batch.
    type SelectRetry: RetryWhen + Clone + Debug;
    /// Type of errors that can occur when creating a new batch.
    type CreateBatchError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for creating a new batch.
    type CreateBatchRetry: RetryWhen + Clone + Debug;
    /// Type of errors that can occur when starting a new batch.
    type StartBatchError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for starting a new batch.
    type StartBatchRetry: RetryWhen + Debug;
    /// Type of information given by a [`RetryResult`] for aborting a
    /// batch creation.
    type AbortBatchRetry: RetryWhen + Clone + Debug;
    /// Type of selection cache used in
    /// [`select`](PushStreamPrivate::select).
    type Selections: Clone + Default;
    /// Type of batch cache used in
    /// [`start_batch`](PushStreamPrivate::create_batch).
    type StartBatchStreamBatches: Clone + Default;

    /// Create an empty
    /// [`Selections`](PushStreamPrivate::Selections).
    #[inline]
    fn empty_selections(&self) -> Self::Selections {
        Self::Selections::default()
    }

    /// Create an empty
    /// [`Selections`](PushStreamPrivate::Selections) with a size hint.
    fn empty_selections_with_capacity(
        #[allow(unused_variables)] size: usize
    ) -> Self::Selections {
        Self::Selections::default()
    }

    /// Create an empty
    /// [`StartBatchStreamBatches`](PushStreamPrivate::StartBatchStreamBatches).
    #[inline]
    fn empty_batches(&self) -> Self::StartBatchStreamBatches {
        Self::StartBatchStreamBatches::default()
    }

    /// Create an empty
    /// [`StartBatchStreamBatches`](PushStreamPrivate::StartBatchStreamBatches).
    fn empty_batches_with_capacity(
        #[allow(unused_variables)] size: usize
    ) -> Self::StartBatchStreamBatches {
        Self::StartBatchStreamBatches::default()
    }

    /// Select streams for a new batch.
    ///
    /// This will do any stream selection, and will record decisions
    /// in `selections`.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `selections`:
    ///   [`Selections`](PushStreamPrivate::Selections) into which to
    ///   save selections.
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing no information.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
    fn select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<Self::PullStreams>
    );

    /// Retry a previous call to [`select`](PushStreamPrivate::select).
    ///
    /// This allows a call to [`select`](PushStreamPrivate::select)
    /// that had returned a [`Retry`](RetryResult::Retry) to be
    /// retried in an implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `selections`:
    ///   [`Selections`](PushStreamPrivate::Selections) into which to
    ///   save selections.
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`select`](PushStreamPrivate::select).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing no information.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
    fn retry_select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections,
        retry: Self::SelectRetry
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<Self::PullStreams>
    );

    /// Retry a previously-failed call to
    /// [`select`](PushStreamPrivate::select).
    ///
    /// This allows a call to `select` that had returned a recoverable
    /// error to be retried in an implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `selections`:
    ///   [`Selections`](PushStreamPrivate::Selections) into which to
    ///   save selections.
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`select`](PushStreamPrivate::select).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing no information.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
    fn complete_select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections,
        err: <Self::SelectError as RecoverableError>::Completable
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<Self::PullStreams>
    );

    /// Create a new batch.
    ///
    /// This creates a new batch, referenced by a
    /// [`BatchID`](PushStream::BatchID).  This is not meant to be
    /// used directly in most cases;
    /// [`start_batch`](PushStreamPrivate::start_batch) should be used
    /// instead.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `batches`:
    ///   [`StartBatchStreamBatches`](PushStreamPrivate::StartBatchStreamBatches)
    ///   into which to record batch IDs.
    ///
    /// - `selections`: [`Selections`](PushStreamPrivate::Selections)
    ///   populated by a previous call to
    ///   [`select`](PushStreamPrivate::select).
    fn create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    >;

    /// Retry a previous call to
    /// [`create_batch`](PushStreamPrivate::create_batch).
    ///
    /// This allows a call to
    /// [`create_batch`](PushStreamPrivate::create_batch) that had
    /// returned a [`Retry`](RetryResult::Retry) to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `batches`:
    ///   [`StartBatchStreamBatches`](PushStreamPrivate::StartBatchStreamBatches)
    ///   into which to record batch IDs.
    ///
    /// - `selections`: [`Selections`](PushStreamPrivate::Selections)
    ///   populated by a previous call to
    ///   [`select`](PushStreamPrivate::select).
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`create_batch`](PushStreamPrivate::create_batch).
    fn retry_create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections,
        retry: Self::CreateBatchRetry
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    >;

    /// Retry a previously-failed call to
    /// [`create_batch`](PushStreamPrivate::create_batch).
    ///
    /// This allows a call to
    /// [`create_batch`](PushStreamPrivate::create_batch) that had
    /// returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `batches`:
    ///   [`StartBatchStreamBatches`](PushStreamPrivate::StartBatchStreamBatches)
    ///   into which to record batch IDs.
    ///
    /// - `selections`: [`Selections`](PushStreamPrivate::Selections)
    ///   populated by a previous call to
    ///   [`create_batch`](PushStreamPrivate::create_batch).
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`create_batch`](PushStreamPrivate::create_batch).
    fn complete_create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections,
        err: <Self::CreateBatchError as RecoverableError>::Completable
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    >;

    /// Start a new batch.
    ///
    /// This creates a new batch, referenced by a
    /// [`BatchID`](PushStream::BatchID), to which messages can be added
    /// using functionality in [`PushStreamAdd`].
    ///
    /// Depending on the implementation, this may allocate resources
    /// on the underlying stream that will need to be freed using
    /// [`finish_batch`](PushStream::finish_batch) or
    /// [`cancel_batch`](PushStream::cancel_batch).
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing the
    ///    batch ID of the new batch.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
    fn start_batch(
        &mut self,
        ctx: &mut Ctx
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<Self::PullStreams>
    );

    /// Retry a previous call to
    /// [`start_batch`](PushStreamShared::start_batch).
    ///
    /// This allows a call to
    /// [`start_batch`](PushStreamPrivate::start_batch) that had
    /// returned a [`Retry`](RetryResult::Retry) to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`start_batch`](PushStreamPrivate::start_batch).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing the
    ///    batch ID of the new batch.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
    fn retry_start_batch(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::StartBatchRetry
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<Self::PullStreams>
    );

    /// Retry a previously-failed call to
    /// [`start_batch`](PushStreamPrivate::start_batch).
    ///
    /// This allows a call to
    /// [`start_batch`](PushStreamPrivate::start_batch) that had
    /// returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`start_batch`](PushStreamPrivate::start_batch).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing the
    ///    batch ID of the new batch.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
    fn complete_start_batch(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::StartBatchError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<Self::PullStreams>
    );

    /// Abort a previously-failed call to
    /// [`start_batch`](PushStreamPrivate::start_batch).
    ///
    /// This will release any resources that were allocated in the
    /// call to [`start_batch`](PushStreamPrivate::start_batch).
    ///
    /// In order to avoid an endless cycle, this represents a
    /// "best-effort", and will not return an error.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `flags`: The [`StreamFlags`](PushStream::StreamFlags) used
    ///   to prevent a batch from being aborted multiple times on the
    ///   same stream..
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`start_batch`](PushStreamPrivate::start_batch).
    fn abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        err: <Self::StartBatchError as RecoverableError>::Permanent
    ) -> RetryResult<(), Self::AbortBatchRetry>;

    /// Retry a previous call to
    /// [`abort_start_batch`](PushStreamPrivate::abort_start_batch).
    ///
    /// This allows a call to
    /// [`abort_start_batch`](PushStreamPrivate::abort_start_batch)
    /// that had returned a [`Retry`](RetryResult::Retry) to be
    /// retried in an implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `flags`: The [`StreamFlags`](PushStream::StreamFlags) used
    ///   to prevent a batch from being aborted multiple times on the
    ///   same stream..
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`abort_start_batch`](PushStreamPrivate::abort_start_batch).
    fn retry_abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        retry: Self::AbortBatchRetry
    ) -> RetryResult<(), Self::AbortBatchRetry>;
}

/// Trait for selecting and sending fragments for
/// [`LargeObjProto`](crate::large_obj::LargeObjProto).
///
/// This trait provides [`push_frags`](LargeObjStream::push_frags),
/// which is used by
/// [`LargeObjProto`](crate::large_obj::LargeObjProto) to send
/// fragments.
///
/// # Type Parameters
///
/// - `Ctx`: Type of contexts.
pub trait LargeObjStream<Ctx>: PullStreamsOutput {
    /// Type of errors that can occur when sending a fragment.
    type PushFragError: RecoverableError;
    /// Type of information given by a [`RetryResult`] for sending a
    /// single message.
    type PushFragRetry: RetryWhen + Clone + Debug;
    /// Type of outbound fragment structures.
    type Frags: Frags;
    // XXX This needs to be merged with PushStreamPartyID.
    /// Type of sets of counterparties.
    type Parties;

    /// Select and push fragments.
    ///
    /// This will use `frags` to select fragments and send them.  For
    /// streams with multiple substreams, different fragments may be
    /// selected for each substream.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `id`: The tranfer ID.
    ///
    /// - `frags`: The [`Frags`] instance to use for selecting fragments.
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing a pair
    ///    containing the next time to push fragments, and the set of
    ///    parties for which fragments were pushed.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    );

    /// Retry a previous call to
    /// [`push_frags`](LargeObjStream::push_frags).
    ///
    /// This allows a call to
    /// [`push_frags`](LargeObjStream::push_frags) that had
    /// returned a [`Retry`](RetryResult::Retry) to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `id`: The tranfer ID.
    ///
    /// - `frags`: The [`Frags`] instance to use for selecting fragments.
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`push_frags`](LargeObjStream::push_frags).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing a pair
    ///    containing the next time to push fragments, and the set of
    ///    parties for which fragments were pushed.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    );

    /// Retry a previously-failed call to
    /// [`push_frags`](LargeObjStream::push_frags).
    ///
    /// This allows a call to
    /// [`push_frags`](LargeObjStream::push_frags) that had
    /// returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `id`: The tranfer ID.
    ///
    /// - `frags`: The [`Frags`] instance to use for selecting fragments.
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`push_frags`](LargeObjStream::push_frags).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing a pair
    ///    containing the next time to push fragments, and the set of
    ///    parties for which fragments were pushed.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    );
}

/// Trait for selecting and sending fragments for
/// [`LargeObjProto`](crate::large_obj::LargeObjProto).
///
/// This trait provides [`push_offer`](LargeObjOfferStream::push_offer),
/// which is used by
/// [`LargeObjProto`](crate::large_obj::LargeObjProto) to send
/// fragments for an offer.
///
/// # Type Parameters
///
/// - `H`: Type of
///   [`HashAlgo`](constellation_common::hashid::HashAlgo) for hashes.
///
/// - `Ctx`: Type of contexts.
pub trait LargeObjOfferStream<H, Ctx>: LargeObjStream<Ctx>
where
    H: HashID {
    /// Type of errors that can occur when sending an offer.
    type PushOfferError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for sending an
    /// offer.
    type PushOfferRetry: RetryWhen + Clone + Debug;

    /// Select and push fragments.
    ///
    /// This will use `frags` to select fragments and send them.  For
    /// streams with multiple substreams, different fragments may be
    /// selected for each substream.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `hash`: The message hash.
    ///
    /// - `frags`: The [`Frags`] instance to use for selecting fragments.
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing a pair
    ///    containing the next time to push fragments, and the set of
    ///    parties for which fragments were pushed.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    );

    /// Retry a previous call to
    /// [`push_offer`](LargeObjOfferStream::push_offer).
    ///
    /// This allows a call to
    /// [`push_offer`](LargeObjOfferStream::push_offer) that had
    /// returned a [`Retry`](RetryResult::Retry) to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `hash`: The message hash.
    ///
    /// - `frags`: The [`Frags`] instance to use for selecting fragments.
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`push_offer`](LargeObjOfferStream::push_offer).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing a pair
    ///    containing the next time to push fragments, and the set of
    ///    parties for which fragments were pushed.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    );

    /// Retry a previously-failed call to
    /// [`push_offer`](LargeObjOfferStream::push_offer).
    ///
    /// This allows a call to
    /// [`push_offer`](LargeObjOfferStream::push_offer) that had
    /// returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `hash`: The message hash.
    ///
    /// - `frags`: The [`Frags`] instance to use for selecting fragments.
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`push_offer`](LargeObjOfferStream::push_offer).
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. A nested [`Result`]/[`RetryIndefResult`] providing a pair
    ///    containing the next time to push fragments, and the set of
    ///    parties for which fragments were pushed.
    ///
    /// 1. The [`PullStream`]s that were created, if any.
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
        Option<Self::PullStreams>
    );
}

/// Helper trait for sending single messages on shared streams.
///
/// This trait implements functionality for sending a single message
/// on a shared [`PushStream`] instance, where multiple recipient
/// parties may be specified.  In many cases, this will be a "derived
/// form", using the batching functionality to send a batch of size
/// one.  In some cases; however, it may be a more efficient
/// implementation.
///
/// # Type Parameters
///
/// - `T`: Type of messages.
///
/// - `Ctx`: Type of contexts.
pub trait PushStreamSharedSingle<T, Ctx>:
    PushStreamAdd<T, Ctx> + PushStreamShared<Ctx> {
    /// Type of errors that can occur when sending a single message.
    type PushError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for sending a
    /// single message.
    type PushRetry: RetryWhen + Debug;
    /// Type of errors that can occur when canceling a failed single
    /// message.
    type CancelPushError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for canceling a
    /// single message.
    type CancelPushRetry: RetryWhen + Debug;

    /// Push a single message into the stream.
    ///
    /// Semantically, this is the equivalent of generating a
    /// single-element batch, and may often be implemented that way.
    /// The batch ID returned is for downstream tracking purposes, and
    /// can be used as the equivalent of a message ID.
    ///
    /// # Type Parameters
    ///
    /// - `I`: Type of [`Iterator`]s of
    ///   [`PartyID`](PushStreamPartyID::PartyID)s.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `parties`: [`Iterator`] of
    ///   [`PartyID`](PushStreamPartyID::PartyID)s for which to create
    ///   the batch.
    ///
    /// - `msg`: Message to send.
    fn push<'a, I>(
        &mut self,
        ctx: &mut Ctx,
        parties: I,
        msg: &T
    ) -> (
        Result<
            RetryIndefResult<
                Self::BatchID,
                Self::PushRetry,
                Parties<Self::IndefParties>
            >,
            Self::PushError
        >,
        Option<Self::PullStreams>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a;

    /// Retry a previous call to [`push`](PushStreamSharedSingle::push).
    ///
    /// This allows a call to [`push`](PushStreamSharedSingle::push)
    /// that had returned a [`Retry`](RetryResult::Retry) to be
    /// retried in an implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `msg`: Message to send.
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`push`](PushStreamSharedSingle::push).
    fn retry_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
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
        Option<Self::PullStreams>
    );

    /// Retry a previously-failed call to
    /// [`push`](PushStreamSharedSingle::push).
    ///
    /// This allows a call to [`push`](PushStreamSharedSingle::push)
    /// that had returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `msg`: Message to send.
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`push`](PushStreamSharedSingle::push).
    fn complete_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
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
        Option<Self::PullStreams>
    );

    /// Cancel a previously-failed call to
    /// [`push`](PushStreamSharedSingle::push).
    ///
    /// This allows a call to [`push`](PushStreamSharedSingle::push)
    /// that had returned a permanent error to be cancelled in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `err`: Permanent error from the previous call to
    ///   [`push`](PushStreamSharedSingle::push).
    fn cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::PushError as RecoverableError>::Permanent
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>;

    /// Retry a previous call to
    /// [`cancel_push`](PushStreamSharedSingle::cancel_push).
    ///
    /// This allows a call to
    /// [`cancel_push`](PushStreamSharedSingle::cancel_push) that had
    /// returned a [`Retry`](RetryResult::Retry) to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`cancel_push`](PushStreamSharedSingle::cancel_push).
    fn retry_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::CancelPushRetry
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>;

    /// Retry a previously-failed call to
    /// [`cancel_push`](PushStreamSharedSingle::cancel_push).
    ///
    /// This allows a call to
    /// [`cancel_push`](PushStreamSharedSingle::cancel_push) that had
    /// returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`cancel_push`](PushStreamSharedSingle::cancel_push).
    fn complete_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::CancelPushError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>;
}

/// Helper trait for sending single messages on single-party streams.
///
/// This trait implements functionality for sending a single message
/// on a shared [`PushStream`] instance, where multiple recipient
/// parties may be specified.  In many cases, this will be a "derived
/// form", using the batching functionality to send a batch of size
/// one.  In some cases; however, it may be a more efficient
/// implementation.
///
/// # Type Parameters
///
/// - `T`: Type of messages.
///
/// - `Ctx`: Type of contexts.
pub trait PushStreamPrivateSingle<T, Ctx>:
    PushStreamAdd<T, Ctx> + PushStreamPrivate<Ctx> {
    /// Type of errors that can occur when sending a single message.
    type PushError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for sending a
    /// single message.
    type PushRetry: RetryWhen + Debug;
    /// Type of errors that can occur when canceling a failed single
    /// message.
    type CancelPushError: RecoverableError + Debug;
    /// Type of information given by a [`RetryResult`] for canceling a
    /// single message.
    type CancelPushRetry: RetryWhen + Debug;

    /// Push a single message into the stream.
    ///
    /// Semantically, this is the equivalent of generating a
    /// single-element batch, and may often be implemented that way.
    /// The batch ID returned is for downstream tracking purposes, and
    /// can be used as the equivalent of a message ID.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `msg`: Message to send.
    fn push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<Self::PullStreams>
    );

    /// Retry a previous call to [`push`](PushStreamPrivateSingle::push).
    ///
    /// This allows a call to [`push`](PushStreamPrivateSingle::push)
    /// that had returned a [`Retry`](RetryResult::Retry) to be
    /// retried in an implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `msg`: Message to send.
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`push`](PushStreamPrivateSingle::push).
    fn retry_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
        retry: Self::PushRetry
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<Self::PullStreams>
    );

    /// Retry a previously-failed call to
    /// [`push`](PushStreamPrivateSingle::push).
    ///
    /// This allows a call to [`push`](PushStreamPrivateSingle::push)
    /// that had returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `msg`: Message to send.
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`push`](PushStreamPrivateSingle::push).
    fn complete_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
        err: <Self::PushError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<Self::PullStreams>
    );

    /// Cancel a previously-failed call to
    /// [`push`](PushStreamPrivateSingle::push).
    ///
    /// This allows a call to [`push`](PushStreamPrivateSingle::push)
    /// that had returned a permanent error to be cancelled in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `err`: Permanent error from the previous call to
    ///   [`push`](PushStreamPrivateSingle::push).
    fn cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::PushError as RecoverableError>::Permanent
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>;

    /// Retry a previous call to
    /// [`cancel_push`](PushStreamPrivateSingle::cancel_push).
    ///
    /// This allows a call to
    /// [`cancel_push`](PushStreamPrivateSingle::cancel_push) that had
    /// returned a [`Retry`](RetryResult::Retry) to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `retry`: Retry information from the previous call to
    ///   [`cancel_push`](PushStreamSharedSingle::cancel_push).
    fn retry_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::CancelPushRetry
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>;

    /// Retry a previously-failed call to
    /// [`cancel_push`](PushStreamPrivateSingle::cancel_push).
    ///
    /// This allows a call to
    /// [`cancel_push`](PushStreamPrivateSingle::cancel_push) that had
    /// returned a recoverable error to be retried in an
    /// implementation-agnostic manner.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `err`: Completable error from the previous call to
    ///   [`cancel_push`](PushStreamPrivateSingle::cancel_push).
    fn complete_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::CancelPushError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>;
}

/// Common datatype used for implementing retry information on streams
/// with substrems.
pub struct StreamRetry<I, T>
where
    T: RetryWhen {
    when: T,
    id: I
}

/// Indicator for some or all parties.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum Parties<P> {
    /// Some subset of parties.
    Some(P),
    /// All parties.
    All
}

/// Unique identifier for streams.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct StreamID<Addr, ChannelID, Param> {
    /// Counterparty address.
    party_addr: Addr,
    /// Specific channel ID.
    channel: ChannelID,
    /// Channel parameter set.
    param: Param
}

/// Batch IDs used by [`CompoundBatches`].
#[derive(Copy, Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CompoundBatchID(usize);

/// Structure for maintaining a collection of compound batches,
/// consisting of multiple individual batches on other streams.
///
/// This type represents common functionality used in the
/// implementation of [`PushStream`] and its sub-traits.  It is often
/// the case that stream combinators will need to store information
/// about a batch that consists of multiple sub-batches on child
/// streams.  This type implements this functionality.
pub struct CompoundBatches<Batch> {
    batches: Vec<Option<Batch>>,
    avail: BitVec,
    config: BatchSlotsConfig
}

/// Wrapper around [`PushStream`] and sub-traits that adds
/// clonability.
pub struct RefCellStream<Inner> {
    inner: Rc<RefCell<Inner>>
}

/// Errors that can occur from [`RefCellStream`]s.
#[derive(Debug)]
pub enum RefCellStreamError<Inner> {
    Inner { error: Inner },
    Borrow
}

/// Error that can occur trying to borrow a [`RefCellStream`]
#[derive(Debug)]
pub struct RefCellStreamBorrowError;

/// Type used to combine results from
/// [`finish_batch`](PushStream::finish_batch) and
/// [`cancel_batch`](PushStream::cancel_batch).
#[derive(Clone, Debug)]
pub enum StreamFinishCancel<Finish, Cancel> {
    /// Result from [`finish_batch`](PushStream::finish_batch).
    Finish {
        /// Result value from [`finish_batch`](PushStream::finish_batch).
        finish: Finish
    },
    /// Result from [`cancel_batch`](PushStream::cancel_batch).
    Cancel {
        /// Result value from [`cancel_batch`](PushStream::cancel_batch).
        cancel: Cancel
    }
}

/// A [`StreamReporter`] that simply ignores all reported streams.
///
/// This is intended primarily for testing.
pub struct PassthruReporter<Addr, Prin, Stream> {
    stream: PhantomData<Stream>,
    prin: PhantomData<Prin>,
    addr: PhantomData<Addr>
}

/// [`PullStream`] [`Iterator`] that returns no streams.
///
/// This is a common utility implementation.
#[derive(Debug, Eq, PartialEq)]
pub struct NullPullStreams<T>(PhantomData<T>);

impl<T> Default for NullPullStreams<T> {
    #[inline]
    fn default() -> Self {
        NullPullStreams(PhantomData)
    }
}

impl<T> IntoIterator for NullPullStreams<T> {
    type IntoIter = Empty<T>;
    type Item = T;

    #[inline]
    fn into_iter(self) -> Empty<T> {
        empty()
    }
}

impl<I, T> PartialEq for StreamRetry<I, T>
where
    T: RetryWhen
{
    #[inline]
    fn eq(
        &self,
        other: &Self
    ) -> bool {
        self.when().eq(&other.when())
    }
}

impl<I, T> Eq for StreamRetry<I, T> where T: RetryWhen {}

impl<I, T> Ord for StreamRetry<I, T>
where
    T: RetryWhen
{
    #[inline]
    fn cmp(
        &self,
        other: &Self
    ) -> Ordering {
        self.when().cmp(&other.when())
    }
}

impl<I, T> PartialOrd for StreamRetry<I, T>
where
    T: RetryWhen
{
    #[inline]
    fn partial_cmp(
        &self,
        other: &Self
    ) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<I, T> RetryWhen for StreamRetry<I, T>
where
    T: RetryWhen
{
    #[inline]
    fn when(&self) -> Instant {
        self.when.when()
    }
}

impl<I, T> StreamRetry<I, T>
where
    T: RetryWhen
{
    #[inline]
    pub(crate) fn new(
        id: I,
        when: T
    ) -> Self {
        StreamRetry { when: when, id: id }
    }

    #[inline]
    pub(crate) fn take(self) -> (I, T) {
        (self.id, self.when)
    }
}

impl<P> Parties<P> {
    #[inline]
    pub fn map<F, Q>(
        self,
        f: F
    ) -> Parties<Q>
    where
        F: FnOnce(P) -> Q {
        match self {
            Parties::All => Parties::All,
            Parties::Some(parties) => Parties::Some(f(parties))
        }
    }
}

impl<Finish, Cancel, T> ErrorReportInfo<T>
    for StreamFinishCancel<Finish, Cancel>
where
    Finish: ErrorReportInfo<T>,
    Cancel: ErrorReportInfo<T>
{
    #[inline]
    fn report_info(&self) -> Option<T> {
        match self {
            StreamFinishCancel::Finish { finish } => finish.report_info(),
            StreamFinishCancel::Cancel { cancel } => cancel.report_info()
        }
    }
}

impl<Finish, Cancel> RecoverableError for StreamFinishCancel<Finish, Cancel>
where
    Finish: RecoverableError,
    Cancel: RecoverableError
{
    type Completable =
        StreamFinishCancel<Finish::Completable, Cancel::Completable>;
    type Permanent = StreamFinishCancel<Finish::Permanent, Cancel::Permanent>;

    #[inline]
    fn split(self) -> (Option<Self::Completable>, Option<Self::Permanent>) {
        match self {
            StreamFinishCancel::Finish { finish } => {
                let (completable, permanent) = finish.split();

                (
                    completable
                        .map(|err| StreamFinishCancel::Finish { finish: err }),
                    permanent
                        .map(|err| StreamFinishCancel::Finish { finish: err })
                )
            }
            StreamFinishCancel::Cancel { cancel } => {
                let (completable, permanent) = cancel.split();

                (
                    completable
                        .map(|err| StreamFinishCancel::Cancel { cancel: err }),
                    permanent
                        .map(|err| StreamFinishCancel::Cancel { cancel: err })
                )
            }
        }
    }
}

impl<Finish, Cancel> ScopedError for StreamFinishCancel<Finish, Cancel>
where
    Finish: ScopedError,
    Cancel: ScopedError
{
    #[inline]
    fn scope(&self) -> ErrorScope {
        match self {
            StreamFinishCancel::Finish { finish } => finish.scope(),
            StreamFinishCancel::Cancel { cancel } => cancel.scope()
        }
    }
}

impl<Finish, Cancel> RetryWhen for StreamFinishCancel<Finish, Cancel>
where
    Finish: RetryWhen,
    Cancel: RetryWhen
{
    #[inline]
    fn when(&self) -> Instant {
        match self {
            StreamFinishCancel::Finish { finish } => finish.when(),
            StreamFinishCancel::Cancel { cancel } => cancel.when()
        }
    }
}

impl<Inner, T> ErrorReportInfo<T> for RefCellStreamError<Inner>
where
    Inner: ErrorReportInfo<T>
{
    #[inline]
    fn report_info(&self) -> Option<T> {
        if let RefCellStreamError::Inner { error } = self {
            error.report_info()
        } else {
            None
        }
    }
}

impl<Addr, ChannelID, Param> StreamID<Addr, ChannelID, Param>
where
    Addr: Display,
    ChannelID: Display,
    Param: Display
{
    /// Create a new `StreamID`.
    ///
    /// # Parameters
    ///
    /// - `party_addr`: Counterpart address.
    ///
    /// - `channel`: The channel ID.
    ///
    /// - `param`: The channel parameter.
    #[inline]
    pub fn new(
        party_addr: Addr,
        channel: ChannelID,
        param: Param
    ) -> Self {
        StreamID {
            party_addr: party_addr,
            channel: channel,
            param: param
        }
    }

    /// Get the counterparty address.
    #[inline]
    pub fn party_addr(&self) -> &Addr {
        &self.party_addr
    }

    /// Get the channel ID.
    #[inline]
    pub fn channel(&self) -> &ChannelID {
        &self.channel
    }

    /// Get the parameter.
    #[inline]
    pub fn param(&self) -> &Param {
        &self.param
    }

    /// Decompose this `StreamID` into its components.
    ///
    /// # Return Value
    ///
    /// Returns a tuple consisting of the following:
    ///
    /// 1. The counterparty address.
    ///
    /// 1. The channel ID.
    ///
    /// 1. The channel param.
    #[inline]
    pub fn take(self) -> (Addr, ChannelID, Param) {
        (self.party_addr, self.channel, self.param)
    }
}

impl<Party, ID, Stream, Inner> StreamReporter<Party, ID, Stream>
    for RefCellStream<Inner>
where
    ID: Clone + Debug + Display + Eq + Hash,
    Inner: StreamReporter<Party, ID, Stream>
{
    type ReportStreamError = RefCellStreamError<Inner::ReportStreamError>;

    #[inline]
    fn report_stream(
        &mut self,
        party: &Party,
        id: ID,
        stream: Stream
    ) -> Result<Option<Stream>, Self::ReportStreamError> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .report_stream(party, id, stream)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }
}

impl<Ctx, Inner> PushStream<Ctx> for RefCellStream<Inner>
where
    Inner: PushStream<Ctx>
{
    type BatchID = Inner::BatchID;
    type CancelBatchError = RefCellStreamError<Inner::CancelBatchError>;
    type CancelBatchRetry = Inner::CancelBatchRetry;
    type FinishBatchError = RefCellStreamError<Inner::FinishBatchError>;
    type FinishBatchRetry = Inner::FinishBatchRetry;
    type ReportError = RefCellStreamError<Inner::ReportError>;
    type StreamFlags = Inner::StreamFlags;

    #[inline]
    fn empty_flags_with_capacity(size: usize) -> Self::StreamFlags {
        Inner::empty_flags_with_capacity(size)
    }

    #[inline]
    fn finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>
    {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .finish_batch(ctx, flags, batch)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn retry_finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        retry: Self::FinishBatchRetry
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>
    {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .retry_finish_batch(ctx, flags, batch, retry)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn complete_finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        err: <Self::FinishBatchError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>
    {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .complete_finish_batch(ctx, flags, batch, err)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>
    {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .cancel_batch(ctx, flags, batch)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn retry_cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        retry: Self::CancelBatchRetry
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>
    {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .retry_cancel_batch(ctx, flags, batch, retry)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn complete_cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        err: <Self::CancelBatchError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>
    {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .complete_cancel_batch(ctx, flags, batch, err)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn cancel_batches(&mut self) {
        match self.inner.try_borrow_mut() {
            Ok(mut guard) => guard.cancel_batches(),
            Err(_) => {
                error!(target: "ref-cell-stream",
                       "try_borrow_mut failed");
            }
        }
    }

    #[inline]
    fn report_failure(
        &mut self,
        batch: &Self::BatchID
    ) -> Result<(), Self::ReportError> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .report_failure(batch)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }
}

impl<Ctx, Inner> StreamRefresh<Ctx> for RefCellStream<Inner>
where
    Inner: StreamRefresh<Ctx>
{
    type RefreshError = RefCellStreamError<Inner::RefreshError>;
    type RefreshRetry = Inner::RefreshRetry;

    #[inline]
    fn refresh(
        &mut self,
        ctx: &mut Ctx
    ) -> Result<
        RetryResult<Option<Instant>, Self::RefreshRetry>,
        Self::RefreshError
    > {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .refresh(ctx)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn retry_refresh(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::RefreshRetry
    ) -> Result<
        RetryResult<Option<Instant>, Self::RefreshRetry>,
        Self::RefreshError
    > {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .retry_refresh(ctx, retry)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn complete_refresh(
        &mut self,
        ctx: &mut Ctx,
        errs: <Self::RefreshError as RecoverableError>::Completable
    ) -> Result<
        RetryResult<Option<Instant>, Self::RefreshRetry>,
        Self::RefreshError
    > {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .complete_refresh(ctx, errs)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }
}

impl<Inner, Error> PushStreamReportError<Error> for RefCellStream<Inner>
where
    Inner: PushStreamReportError<Error>
{
    type ReportError = RefCellStreamError<
        <Inner as PushStreamReportError<Error>>::ReportError
    >;

    #[inline]
    fn report_error(
        &mut self,
        error: &Error
    ) -> Result<(), Self::ReportError> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .report_error(error)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }
}

impl<Inner, Error, Batch> PushStreamReportBatchError<Error, Batch>
    for RefCellStream<Inner>
where
    Inner: PushStreamReportBatchError<Error, Batch>
{
    type ReportBatchError = RefCellStreamError<
        <Inner as PushStreamReportBatchError<Error, Batch>>::ReportBatchError
    >;

    #[inline]
    fn report_error_with_batch(
        &mut self,
        batch: &Batch,
        error: &Error
    ) -> Result<(), Self::ReportBatchError> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .report_error_with_batch(batch, error)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }
}

impl<T, Ctx, Inner> PushStreamAdd<T, Ctx> for RefCellStream<Inner>
where
    Inner: PushStreamAdd<T, Ctx>
{
    type AddError = RefCellStreamError<Inner::AddError>;
    type AddRetry = Inner::AddRetry;

    #[inline]
    fn add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &T,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .add(ctx, flags, msg, batch)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn retry_add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &T,
        batch: &Self::BatchID,
        retry: Self::AddRetry
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .retry_add(ctx, flags, msg, batch, retry)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn complete_add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &T,
        batch: &Self::BatchID,
        err: <Self::AddError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .complete_add(ctx, flags, msg, batch, err)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }
}

impl<Inner> PushStreamPartyID for RefCellStream<Inner>
where
    Inner: PushStreamPartyID
{
    type PartyID = Inner::PartyID;
}

impl<Inner> PushStreamParties for RefCellStream<Inner>
where
    Inner: PushStreamParties
{
    type PartiesError = RefCellStreamError<Inner::PartiesError>;
    type PartiesIter = Inner::PartiesIter;
    type PartyInfo = Inner::PartyInfo;

    #[inline]
    fn parties(&self) -> Result<Inner::PartiesIter, Self::PartiesError> {
        self.inner
            .try_borrow()
            .map_err(|_| RefCellStreamError::Borrow)?
            .parties()
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }
}

impl<Inner> PullStreamsOutput for RefCellStream<Inner>
where
    Inner: PullStreamsOutput
{
    type PullStreams = Inner::PullStreams;
}

impl<Ctx, Inner> PushStreamPrivate<Ctx> for RefCellStream<Inner>
where
    Inner: PushStreamPrivate<Ctx>
{
    type AbortBatchRetry = Inner::AbortBatchRetry;
    type CreateBatchError = RefCellStreamError<Inner::CreateBatchError>;
    type CreateBatchRetry = Inner::CreateBatchRetry;
    type SelectError = RefCellStreamError<Inner::SelectError>;
    type SelectRetry = Inner::SelectRetry;
    type Selections = Inner::Selections;
    type StartBatchError = RefCellStreamError<Inner::StartBatchError>;
    type StartBatchRetry = Inner::StartBatchRetry;
    type StartBatchStreamBatches = Inner::StartBatchStreamBatches;

    #[inline]
    fn empty_selections_with_capacity(size: usize) -> Self::Selections {
        Inner::empty_selections_with_capacity(size)
    }

    #[inline]
    fn empty_batches_with_capacity(
        size: usize
    ) -> Self::StartBatchStreamBatches {
        Inner::empty_batches_with_capacity(size)
    }

    #[inline]
    fn select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.select(ctx, selections);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn retry_select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections,
        retry: Self::SelectRetry
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.retry_select(ctx, selections, retry);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn complete_select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections,
        err: <Self::SelectError as RecoverableError>::Completable
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.complete_select(ctx, selections, err);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    > {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .create_batch(ctx, batches, selections)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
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
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .retry_create_batch(ctx, batches, selections, retry)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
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
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .complete_create_batch(ctx, batches, selections, err)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn start_batch(
        &mut self,
        ctx: &mut Ctx
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.start_batch(ctx);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn retry_start_batch(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::StartBatchRetry
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.retry_start_batch(ctx, retry);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn complete_start_batch(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::StartBatchError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.complete_start_batch(ctx, err);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        err: <Self::StartBatchError as RecoverableError>::Permanent
    ) -> RetryResult<(), Self::AbortBatchRetry> {
        match err {
            RefCellStreamError::Inner { error } => {
                match self.inner.try_borrow_mut() {
                    Ok(mut guard) => guard.abort_start_batch(ctx, flags, error),
                    Err(_) => {
                        error!(target: "ref-cell-stream",
                           "try_borrow_mut failed");

                        RetryResult::Success(())
                    }
                }
            }
            RefCellStreamError::Borrow => {
                warn!(target: "threaded-stream",
                      "could not cancel batch with error: mutex poisoned");

                RetryResult::Success(())
            }
        }
    }

    #[inline]
    fn retry_abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        retry: Self::AbortBatchRetry
    ) -> RetryResult<(), Self::AbortBatchRetry> {
        match self.inner.try_borrow_mut() {
            Ok(mut guard) => guard.retry_abort_start_batch(ctx, flags, retry),
            Err(_) => {
                error!(target: "ref-cell-stream",
                       "try_borrow_mut failed");

                RetryResult::Success(())
            }
        }
    }
}

impl<Ctx, Inner> PushStreamShared<Ctx> for RefCellStream<Inner>
where
    Inner: PushStreamShared<Ctx>
{
    type AbortBatchRetry = Inner::AbortBatchRetry;
    type BatchPartiesError = RefCellStreamError<Inner::BatchPartiesError>;
    type BatchPartiesIter = Inner::BatchPartiesIter;
    type CreateBatchError = RefCellStreamError<Inner::CreateBatchError>;
    type CreateBatchRetry = Inner::CreateBatchRetry;
    type IndefParties = Inner::IndefParties;
    type SelectError = RefCellStreamError<Inner::SelectError>;
    type SelectRetry = Inner::SelectRetry;
    type Selections = Inner::Selections;
    type StartBatchError = RefCellStreamError<Inner::StartBatchError>;
    type StartBatchRetry = Inner::StartBatchRetry;
    type StartBatchStreamBatches = Inner::StartBatchStreamBatches;

    #[inline]
    fn empty_selections_with_capacity(size: usize) -> Self::Selections {
        Inner::empty_selections_with_capacity(size)
    }

    #[inline]
    fn empty_batches_with_capacity(
        size: usize
    ) -> Self::StartBatchStreamBatches {
        Inner::empty_batches_with_capacity(size)
    }

    #[inline]
    fn batch_parties(
        &self,
        batch_id: &Self::BatchID
    ) -> Result<Self::BatchPartiesIter, Self::BatchPartiesError> {
        self.inner
            .try_borrow()
            .map_err(|_| RefCellStreamError::Borrow)?
            .batch_parties(batch_id)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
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
        Option<Self::PullStreams>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.select(ctx, selections, parties);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.retry_select(ctx, selections, retry);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.complete_select(ctx, selections, err);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    > {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .create_batch(ctx, batches, selections)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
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
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .retry_create_batch(ctx, batches, selections, retry)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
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
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .complete_create_batch(ctx, batches, selections, err)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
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
        Option<Self::PullStreams>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.start_batch(ctx, parties);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.retry_start_batch(ctx, retry);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.complete_start_batch(ctx, err);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        err: <Self::StartBatchError as RecoverableError>::Permanent
    ) -> RetryResult<(), Self::AbortBatchRetry> {
        match err {
            RefCellStreamError::Inner { error } => {
                match self.inner.try_borrow_mut() {
                    Ok(mut guard) => guard.abort_start_batch(ctx, flags, error),
                    Err(_) => {
                        error!(target: "ref-cell-stream",
                           "try_borrow_mut failed");

                        RetryResult::Success(())
                    }
                }
            }
            RefCellStreamError::Borrow => {
                warn!(target: "threaded-stream",
                      "could not cancel batch with error: mutex poisoned");

                RetryResult::Success(())
            }
        }
    }

    #[inline]
    fn retry_abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        retry: Self::AbortBatchRetry
    ) -> RetryResult<(), Self::AbortBatchRetry> {
        match self.inner.try_borrow_mut() {
            Ok(mut guard) => guard.retry_abort_start_batch(ctx, flags, retry),
            Err(_) => {
                error!(target: "ref-cell-stream",
                       "try_borrow_mut failed");

                RetryResult::Success(())
            }
        }
    }
}

impl<T, Ctx, Inner> PushStreamSharedSingle<T, Ctx> for RefCellStream<Inner>
where
    Inner: PushStreamSharedSingle<T, Ctx>
{
    type CancelPushError = RefCellStreamError<Inner::CancelPushError>;
    type CancelPushRetry = Inner::CancelPushRetry;
    type PushError = RefCellStreamError<Inner::PushError>;
    type PushRetry = Inner::PushRetry;

    #[inline]
    fn push<'a, I>(
        &mut self,
        ctx: &mut Ctx,
        parties: I,
        msg: &T
    ) -> (
        Result<
            RetryIndefResult<
                Self::BatchID,
                Self::PushRetry,
                Parties<Self::IndefParties>
            >,
            Self::PushError
        >,
        Option<Self::PullStreams>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.push(ctx, parties, msg);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn retry_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.retry_push(ctx, msg, retry);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn complete_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.complete_push(ctx, msg, err);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::PushError as RecoverableError>::Permanent
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        match err {
            RefCellStreamError::Inner { error } => self
                .inner
                .try_borrow_mut()
                .map_err(|_| RefCellStreamError::Borrow)?
                .cancel_push(ctx, error)
                .map_err(|err| RefCellStreamError::Inner { error: err }),
            RefCellStreamError::Borrow => Ok(RetryResult::Success(()))
        }
    }

    #[inline]
    fn retry_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::CancelPushRetry
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .retry_cancel_push(ctx, retry)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn complete_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::CancelPushError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .complete_cancel_push(ctx, err)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }
}

impl<T, Ctx, Inner> PushStreamPrivateSingle<T, Ctx> for RefCellStream<Inner>
where
    Inner: PushStreamPrivateSingle<T, Ctx>
{
    type CancelPushError = RefCellStreamError<Inner::CancelPushError>;
    type CancelPushRetry = Inner::CancelPushRetry;
    type PushError = RefCellStreamError<Inner::PushError>;
    type PushRetry = Inner::PushRetry;

    #[inline]
    fn push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.push(ctx, msg);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn retry_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
        retry: Self::PushRetry
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.retry_push(ctx, msg, retry);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn complete_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
        err: <Self::PushError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.complete_push(ctx, msg, err);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
    fn cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::PushError as RecoverableError>::Permanent
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        match err {
            RefCellStreamError::Inner { error } => self
                .inner
                .try_borrow_mut()
                .map_err(|_| RefCellStreamError::Borrow)?
                .cancel_push(ctx, error)
                .map_err(|err| RefCellStreamError::Inner { error: err }),
            RefCellStreamError::Borrow => Ok(RetryResult::Success(()))
        }
    }

    #[inline]
    fn retry_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::CancelPushRetry
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .retry_cancel_push(ctx, retry)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }

    #[inline]
    fn complete_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::CancelPushError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .complete_cancel_push(ctx, err)
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }
}

impl<T, Inner> PullStream<T> for RefCellStream<Inner>
where
    Inner: PullStream<T>
{
    type PullError = RefCellStreamError<Inner::PullError>;

    #[inline]
    fn pull(&mut self) -> Result<T, Self::PullError> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| RefCellStreamError::Borrow)?
            .pull()
            .map_err(|err| RefCellStreamError::Inner { error: err })
    }
}

impl<Ctx, Inner> LargeObjStream<Ctx> for RefCellStream<Inner>
where
    Inner: LargeObjStream<Ctx>
{
    type Frags = Inner::Frags;
    type Parties = Inner::Parties;
    type PushFragError = RefCellStreamError<Inner::PushFragError>;
    type PushFragRetry = Inner::PushFragRetry;

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.push_frags(ctx, id, frags);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) =
                    inner.retry_push_frags(ctx, id, frags, retry);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) =
                    inner.complete_push_frags(ctx, id, frags, err);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }
}

impl<Ctx, H, Inner> LargeObjOfferStream<H, Ctx> for RefCellStream<Inner>
where
    Inner: LargeObjOfferStream<H, Ctx>,
    H: HashID
{
    type PushOfferError = RefCellStreamError<Inner::PushOfferError>;
    type PushOfferRetry = Inner::PushOfferRetry;

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) = inner.push_offer(ctx, hash, frags);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) =
                    inner.retry_push_offer(ctx, hash, frags, retry);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        match self.inner.try_borrow_mut() {
            Ok(mut inner) => {
                let (res, chans) =
                    inner.complete_push_offer(ctx, hash, frags, err);
                let res =
                    res.map_err(|err| RefCellStreamError::Inner { error: err });

                (res, chans)
            }
            Err(_) => (Err(RefCellStreamError::Borrow), None)
        }
    }
}

impl<Prin, Party, ID, Stream, Inner> StreamReporter<Party, ID, Stream>
    for BasicAuthNed<Prin, Inner>
where
    ID: Clone + Debug + Display + Eq + Hash,
    Inner: StreamReporter<Party, ID, Stream>
{
    type ReportStreamError = Inner::ReportStreamError;

    #[inline]
    fn report_stream(
        &mut self,
        party: &Party,
        id: ID,
        stream: Stream
    ) -> Result<Option<Stream>, Self::ReportStreamError> {
        self.get_mut().report_stream(party, id, stream)
    }
}

impl<Prin, Ctx, Inner> PushStream<Ctx> for BasicAuthNed<Prin, Inner>
where
    Inner: PushStream<Ctx>
{
    type BatchID = Inner::BatchID;
    type CancelBatchError = Inner::CancelBatchError;
    type CancelBatchRetry = Inner::CancelBatchRetry;
    type FinishBatchError = Inner::FinishBatchError;
    type FinishBatchRetry = Inner::FinishBatchRetry;
    type ReportError = Inner::ReportError;
    type StreamFlags = Inner::StreamFlags;

    #[inline]
    fn empty_flags_with_capacity(size: usize) -> Self::StreamFlags {
        Inner::empty_flags_with_capacity(size)
    }

    #[inline]
    fn finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>
    {
        self.get_mut().finish_batch(ctx, flags, batch)
    }

    #[inline]
    fn retry_finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        retry: Self::FinishBatchRetry
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>
    {
        self.get_mut().retry_finish_batch(ctx, flags, batch, retry)
    }

    #[inline]
    fn complete_finish_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        err: <Self::FinishBatchError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::FinishBatchRetry>, Self::FinishBatchError>
    {
        self.get_mut().complete_finish_batch(ctx, flags, batch, err)
    }

    #[inline]
    fn cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>
    {
        self.get_mut().cancel_batch(ctx, flags, batch)
    }

    #[inline]
    fn retry_cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        retry: Self::CancelBatchRetry
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>
    {
        self.get_mut().retry_cancel_batch(ctx, flags, batch, retry)
    }

    #[inline]
    fn complete_cancel_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        batch: &Self::BatchID,
        err: <Self::CancelBatchError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelBatchRetry>, Self::CancelBatchError>
    {
        self.get_mut().complete_cancel_batch(ctx, flags, batch, err)
    }

    #[inline]
    fn cancel_batches(&mut self) {
        self.get_mut().cancel_batches()
    }

    #[inline]
    fn report_failure(
        &mut self,
        batch: &Self::BatchID
    ) -> Result<(), Self::ReportError> {
        self.get_mut().report_failure(batch)
    }
}

impl<Prin, Ctx, Inner> StreamRefresh<Ctx> for BasicAuthNed<Prin, Inner>
where
    Inner: StreamRefresh<Ctx>
{
    type RefreshError = Inner::RefreshError;
    type RefreshRetry = Inner::RefreshRetry;

    #[inline]
    fn refresh(
        &mut self,
        ctx: &mut Ctx
    ) -> Result<
        RetryResult<Option<Instant>, Self::RefreshRetry>,
        Self::RefreshError
    > {
        self.get_mut().refresh(ctx)
    }

    #[inline]
    fn retry_refresh(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::RefreshRetry
    ) -> Result<
        RetryResult<Option<Instant>, Self::RefreshRetry>,
        Self::RefreshError
    > {
        self.get_mut().retry_refresh(ctx, retry)
    }

    #[inline]
    fn complete_refresh(
        &mut self,
        ctx: &mut Ctx,
        errs: <Self::RefreshError as RecoverableError>::Completable
    ) -> Result<
        RetryResult<Option<Instant>, Self::RefreshRetry>,
        Self::RefreshError
    > {
        self.get_mut().complete_refresh(ctx, errs)
    }
}

impl<Prin, Inner, Error> PushStreamReportError<Error>
    for BasicAuthNed<Prin, Inner>
where
    Inner: PushStreamReportError<Error>
{
    type ReportError = <Inner as PushStreamReportError<Error>>::ReportError;

    #[inline]
    fn report_error(
        &mut self,
        error: &Error
    ) -> Result<(), Self::ReportError> {
        self.get_mut().report_error(error)
    }
}

impl<Prin, Inner, Error, Batch> PushStreamReportBatchError<Error, Batch>
    for BasicAuthNed<Prin, Inner>
where
    Inner: PushStreamReportBatchError<Error, Batch>
{
    type ReportBatchError =
        <Inner as PushStreamReportBatchError<Error, Batch>>::ReportBatchError;

    #[inline]
    fn report_error_with_batch(
        &mut self,
        batch: &Batch,
        error: &Error
    ) -> Result<(), Self::ReportBatchError> {
        self.get_mut().report_error_with_batch(batch, error)
    }
}

impl<Prin, T, Ctx, Inner> PushStreamAdd<T, Ctx> for BasicAuthNed<Prin, Inner>
where
    Inner: PushStreamAdd<T, Ctx>
{
    type AddError = Inner::AddError;
    type AddRetry = Inner::AddRetry;

    #[inline]
    fn add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &T,
        batch: &Self::BatchID
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError> {
        self.get_mut().add(ctx, flags, msg, batch)
    }

    #[inline]
    fn retry_add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &T,
        batch: &Self::BatchID,
        retry: Self::AddRetry
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError> {
        self.get_mut().retry_add(ctx, flags, msg, batch, retry)
    }

    #[inline]
    fn complete_add(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        msg: &T,
        batch: &Self::BatchID,
        err: <Self::AddError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::AddRetry>, Self::AddError> {
        self.get_mut().complete_add(ctx, flags, msg, batch, err)
    }
}

impl<Prin, Inner> PushStreamPartyID for BasicAuthNed<Prin, Inner>
where
    Inner: PushStreamPartyID
{
    type PartyID = Inner::PartyID;
}

impl<Prin, Inner> PushStreamParties for BasicAuthNed<Prin, Inner>
where
    Inner: PushStreamParties
{
    type PartiesError = Inner::PartiesError;
    type PartiesIter = Inner::PartiesIter;
    type PartyInfo = Inner::PartyInfo;

    #[inline]
    fn parties(&self) -> Result<Inner::PartiesIter, Self::PartiesError> {
        self.get().parties()
    }
}

impl<Prin, Inner> PullStreamsOutput for BasicAuthNed<Prin, Inner>
where
    Inner: PullStreamsOutput
{
    type PullStreams = Inner::PullStreams;
}

impl<Prin, Ctx, Inner> PushStreamPrivate<Ctx> for BasicAuthNed<Prin, Inner>
where
    Inner: PushStreamPrivate<Ctx>
{
    type AbortBatchRetry = Inner::AbortBatchRetry;
    type CreateBatchError = Inner::CreateBatchError;
    type CreateBatchRetry = Inner::CreateBatchRetry;
    type SelectError = Inner::SelectError;
    type SelectRetry = Inner::SelectRetry;
    type Selections = Inner::Selections;
    type StartBatchError = Inner::StartBatchError;
    type StartBatchRetry = Inner::StartBatchRetry;
    type StartBatchStreamBatches = Inner::StartBatchStreamBatches;

    #[inline]
    fn empty_selections_with_capacity(size: usize) -> Self::Selections {
        Inner::empty_selections_with_capacity(size)
    }

    #[inline]
    fn empty_batches_with_capacity(
        size: usize
    ) -> Self::StartBatchStreamBatches {
        Inner::empty_batches_with_capacity(size)
    }

    #[inline]
    fn select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<Self::PullStreams>
    ) {
        self.get_mut().select(ctx, selections)
    }

    #[inline]
    fn retry_select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections,
        retry: Self::SelectRetry
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<Self::PullStreams>
    ) {
        self.get_mut().retry_select(ctx, selections, retry)
    }

    #[inline]
    fn complete_select(
        &mut self,
        ctx: &mut Ctx,
        selections: &mut Self::Selections,
        err: <Self::SelectError as RecoverableError>::Completable
    ) -> (
        Result<RetryIndefResult<(), Self::SelectRetry>, Self::SelectError>,
        Option<Self::PullStreams>
    ) {
        self.get_mut().complete_select(ctx, selections, err)
    }

    #[inline]
    fn create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    > {
        self.get_mut().create_batch(ctx, batches, selections)
    }

    #[inline]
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
        self.get_mut()
            .retry_create_batch(ctx, batches, selections, retry)
    }

    #[inline]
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
        self.get_mut()
            .complete_create_batch(ctx, batches, selections, err)
    }

    #[inline]
    fn start_batch(
        &mut self,
        ctx: &mut Ctx
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<Self::PullStreams>
    ) {
        self.get_mut().start_batch(ctx)
    }

    #[inline]
    fn retry_start_batch(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::StartBatchRetry
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<Self::PullStreams>
    ) {
        self.get_mut().retry_start_batch(ctx, retry)
    }

    #[inline]
    fn complete_start_batch(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::StartBatchError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::StartBatchRetry>,
            Self::StartBatchError
        >,
        Option<Self::PullStreams>
    ) {
        self.get_mut().complete_start_batch(ctx, err)
    }

    #[inline]
    fn abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        err: <Self::StartBatchError as RecoverableError>::Permanent
    ) -> RetryResult<(), Self::AbortBatchRetry> {
        self.get_mut().abort_start_batch(ctx, flags, err)
    }

    #[inline]
    fn retry_abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        retry: Self::AbortBatchRetry
    ) -> RetryResult<(), Self::AbortBatchRetry> {
        self.get_mut().retry_abort_start_batch(ctx, flags, retry)
    }
}

impl<Prin, Ctx, Inner> PushStreamShared<Ctx> for BasicAuthNed<Prin, Inner>
where
    Inner: PushStreamShared<Ctx>
{
    type AbortBatchRetry = Inner::AbortBatchRetry;
    type BatchPartiesError = Inner::BatchPartiesError;
    type BatchPartiesIter = Inner::BatchPartiesIter;
    type CreateBatchError = Inner::CreateBatchError;
    type CreateBatchRetry = Inner::CreateBatchRetry;
    type IndefParties = Inner::IndefParties;
    type SelectError = Inner::SelectError;
    type SelectRetry = Inner::SelectRetry;
    type Selections = Inner::Selections;
    type StartBatchError = Inner::StartBatchError;
    type StartBatchRetry = Inner::StartBatchRetry;
    type StartBatchStreamBatches = Inner::StartBatchStreamBatches;

    #[inline]
    fn empty_selections_with_capacity(size: usize) -> Self::Selections {
        Inner::empty_selections_with_capacity(size)
    }

    #[inline]
    fn empty_batches_with_capacity(
        size: usize
    ) -> Self::StartBatchStreamBatches {
        Inner::empty_batches_with_capacity(size)
    }

    #[inline]
    fn batch_parties(
        &self,
        batch_id: &Self::BatchID
    ) -> Result<Self::BatchPartiesIter, Self::BatchPartiesError> {
        self.get().batch_parties(batch_id)
    }

    #[inline]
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
        Option<Self::PullStreams>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a {
        self.get_mut().select(ctx, selections, parties)
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().retry_select(ctx, selections, retry)
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().complete_select(ctx, selections, err)
    }

    #[inline]
    fn create_batch(
        &mut self,
        ctx: &mut Ctx,
        batches: &mut Self::StartBatchStreamBatches,
        selections: &Self::Selections
    ) -> Result<
        RetryResult<Self::BatchID, Self::CreateBatchRetry>,
        Self::CreateBatchError
    > {
        self.get_mut().create_batch(ctx, batches, selections)
    }

    #[inline]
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
        self.get_mut()
            .retry_create_batch(ctx, batches, selections, retry)
    }

    #[inline]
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
        self.get_mut()
            .complete_create_batch(ctx, batches, selections, err)
    }

    #[inline]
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
        Option<Self::PullStreams>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a {
        self.get_mut().start_batch(ctx, parties)
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().retry_start_batch(ctx, retry)
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().complete_start_batch(ctx, err)
    }

    #[inline]
    fn abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        err: <Self::StartBatchError as RecoverableError>::Permanent
    ) -> RetryResult<(), Self::AbortBatchRetry> {
        self.get_mut().abort_start_batch(ctx, flags, err)
    }

    #[inline]
    fn retry_abort_start_batch(
        &mut self,
        ctx: &mut Ctx,
        flags: &mut Self::StreamFlags,
        retry: Self::AbortBatchRetry
    ) -> RetryResult<(), Self::AbortBatchRetry> {
        self.get_mut().retry_abort_start_batch(ctx, flags, retry)
    }
}

impl<Prin, T, Ctx, Inner> PushStreamSharedSingle<T, Ctx>
    for BasicAuthNed<Prin, Inner>
where
    Inner: PushStreamSharedSingle<T, Ctx>
{
    type CancelPushError = Inner::CancelPushError;
    type CancelPushRetry = Inner::CancelPushRetry;
    type PushError = Inner::PushError;
    type PushRetry = Inner::PushRetry;

    #[inline]
    fn push<'a, I>(
        &mut self,
        ctx: &mut Ctx,
        parties: I,
        msg: &T
    ) -> (
        Result<
            RetryIndefResult<
                Self::BatchID,
                Self::PushRetry,
                Parties<Self::IndefParties>
            >,
            Self::PushError
        >,
        Option<Self::PullStreams>
    )
    where
        I: Iterator<Item = &'a Self::PartyID>,
        Self::PartyID: 'a {
        self.get_mut().push(ctx, parties, msg)
    }

    #[inline]
    fn retry_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().retry_push(ctx, msg, retry)
    }

    #[inline]
    fn complete_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().complete_push(ctx, msg, err)
    }

    #[inline]
    fn cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::PushError as RecoverableError>::Permanent
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        self.get_mut().cancel_push(ctx, err)
    }

    #[inline]
    fn retry_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::CancelPushRetry
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        self.get_mut().retry_cancel_push(ctx, retry)
    }

    #[inline]
    fn complete_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::CancelPushError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        self.get_mut().complete_cancel_push(ctx, err)
    }
}

impl<Prin, T, Ctx, Inner> PushStreamPrivateSingle<T, Ctx>
    for BasicAuthNed<Prin, Inner>
where
    Inner: PushStreamPrivateSingle<T, Ctx>
{
    type CancelPushError = Inner::CancelPushError;
    type CancelPushRetry = Inner::CancelPushRetry;
    type PushError = Inner::PushError;
    type PushRetry = Inner::PushRetry;

    #[inline]
    fn push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<Self::PullStreams>
    ) {
        self.get_mut().push(ctx, msg)
    }

    #[inline]
    fn retry_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
        retry: Self::PushRetry
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<Self::PullStreams>
    ) {
        self.get_mut().retry_push(ctx, msg, retry)
    }

    #[inline]
    fn complete_push(
        &mut self,
        ctx: &mut Ctx,
        msg: &T,
        err: <Self::PushError as RecoverableError>::Completable
    ) -> (
        Result<
            RetryIndefResult<Self::BatchID, Self::PushRetry>,
            Self::PushError
        >,
        Option<Self::PullStreams>
    ) {
        self.get_mut().complete_push(ctx, msg, err)
    }

    #[inline]
    fn cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::PushError as RecoverableError>::Permanent
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        self.get_mut().cancel_push(ctx, err)
    }

    #[inline]
    fn retry_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        retry: Self::CancelPushRetry
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        self.get_mut().retry_cancel_push(ctx, retry)
    }

    #[inline]
    fn complete_cancel_push(
        &mut self,
        ctx: &mut Ctx,
        err: <Self::CancelPushError as RecoverableError>::Completable
    ) -> Result<RetryResult<(), Self::CancelPushRetry>, Self::CancelPushError>
    {
        self.get_mut().complete_cancel_push(ctx, err)
    }
}

impl<Prin, T, Inner> PullStream<T> for BasicAuthNed<Prin, Inner>
where
    Inner: PullStream<T>
{
    type PullError = Inner::PullError;

    #[inline]
    fn pull(&mut self) -> Result<T, Self::PullError> {
        self.get_mut().pull()
    }
}

impl<Prin, Ctx, Inner> LargeObjStream<Ctx> for BasicAuthNed<Prin, Inner>
where
    Inner: LargeObjStream<Ctx>
{
    type Frags = Inner::Frags;
    type Parties = Inner::Parties;
    type PushFragError = Inner::PushFragError;
    type PushFragRetry = Inner::PushFragRetry;

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().push_frags(ctx, id, frags)
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().retry_push_frags(ctx, id, frags, retry)
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().complete_push_frags(ctx, id, frags, err)
    }
}

impl<Prin, Ctx, H, Inner> LargeObjOfferStream<H, Ctx>
    for BasicAuthNed<Prin, Inner>
where
    Inner: LargeObjOfferStream<H, Ctx>,
    H: HashID
{
    type PushOfferError = Inner::PushOfferError;
    type PushOfferRetry = Inner::PushOfferRetry;

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().push_offer(ctx, hash, frags)
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().retry_push_offer(ctx, hash, frags, retry)
    }

    #[inline]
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
        Option<Self::PullStreams>
    ) {
        self.get_mut().complete_push_offer(ctx, hash, frags, err)
    }
}

impl<Inner> Clone for RefCellStream<Inner> {
    #[inline]
    fn clone(&self) -> Self {
        RefCellStream {
            inner: self.inner.clone()
        }
    }
}

impl<Inner> RefCellStream<Inner> {
    /// Create a new `RefCellStream` from its inner stream.
    #[inline]
    pub fn new(inner: Inner) -> Self {
        RefCellStream {
            inner: Rc::new(RefCell::new(inner))
        }
    }

    #[inline]
    pub fn into_inner(self) -> Option<Inner> {
        Rc::into_inner(self.inner).map(|val| val.into_inner())
    }
}

impl<Batch> CompoundBatches<Batch>
where
    Batch: Clone
{
    #[inline]
    pub fn create(config: BatchSlotsConfig) -> CompoundBatches<Batch> {
        CompoundBatches {
            batches: vec![None; config.min_batch_slots()],
            avail: bitvec![1; config.min_batch_slots()],
            config: config
        }
    }

    #[inline]
    pub fn get(
        &self,
        id: &CompoundBatchID
    ) -> Option<&Batch> {
        let idx: usize = id.into();

        self.batches[idx].as_ref()
    }

    #[inline]
    pub fn get_mut(
        &mut self,
        id: &CompoundBatchID
    ) -> Option<&mut Batch> {
        let idx: usize = id.into();

        self.batches[idx].as_mut()
    }

    pub fn alloc_batch(
        &mut self,
        batch: Batch
    ) -> CompoundBatchID {
        match self.avail.first_one() {
            // We got a batch slot.
            Some(avail) => {
                self.avail.set(avail, false);

                // Smoke-check, make sure there's not a batch still here.
                match self.batches[avail] {
                    None => {
                        self.batches[avail] = Some(batch);

                        trace!(target: "compound-batches",
                               "allocated batch slot {}",
                               avail);

                        CompoundBatchID::from(avail)
                    }
                    // This should never happen.
                    Some(_) => {
                        error!(target: "compound-batches",
                               "batch slot {} has a lingering batch",
                               avail);

                        self.alloc_batch(batch)
                    }
                }
            }
            // We need to expand the batch slots.
            None => {
                let newlen =
                    (self.batches.len() as f32) * self.config.extend_ratio();
                let newlen = newlen.ceil() as usize;
                let newlen = if newlen > self.batches.len() {
                    newlen
                } else {
                    self.batches.len() + 1
                };

                debug!(target: "compound-batches",
                       "expanding batch slots from {} to {}",
                       self.batches.len(), newlen);

                self.avail.resize(newlen, true);
                self.batches.resize(newlen, None);

                self.alloc_batch(batch)
            }
        }
    }

    pub fn free_batch(
        &mut self,
        batch: &CompoundBatchID
    ) {
        // Free the batch slot.
        let idx: usize = batch.into();

        self.batches[idx] = None;
        self.avail.set(idx, true);

        trace!(target: "compound-batches",
               "freed batch slot {}",
               idx);

        // Reduce the number of slots if we need to.
        let nfilled = self.avail.count_ones();
        let fill_ratio = (nfilled as f32) / (self.batches.len() as f32);

        if fill_ratio < self.config.min_fill_ratio() &&
            self.batches.len() > self.config.min_batch_slots()
        {
            trace!(target: "compound-batches",
                   "trying to reduce batch slots (fill ratio = {})",
                   fill_ratio);

            let last_used =
                self.avail.last_zero().unwrap_or(self.batches.len());
            let target =
                (self.batches.len() as f32) * (self.config.reduce_ratio());
            let target = target.floor() as usize;
            let newlen = target.max(last_used);

            debug!(target: "compound-batches",
                   "reducing batch slots from {} to {}",
                   self.batches.len(), newlen);

            self.batches.truncate(newlen);
            self.avail.truncate(newlen);
        }
    }

    pub fn clear(&mut self) {
        self.batches.truncate(self.config.min_batch_slots());
        self.avail.truncate(self.config.min_batch_slots());

        for i in 0..self.config.min_batch_slots() {
            self.batches[i] = None;
            self.avail.set(i, true);
        }
    }
}

impl From<usize> for CompoundBatchID {
    #[inline]
    fn from(val: usize) -> CompoundBatchID {
        CompoundBatchID(val)
    }
}

impl From<&CompoundBatchID> for usize {
    #[inline]
    fn from(val: &CompoundBatchID) -> usize {
        val.0
    }
}

impl From<CompoundBatchID> for usize {
    #[inline]
    fn from(val: CompoundBatchID) -> usize {
        usize::from(&val)
    }
}

impl<Inner> ScopedError for RefCellStreamError<Inner>
where
    Inner: ScopedError
{
    fn scope(&self) -> ErrorScope {
        match self {
            RefCellStreamError::Inner { error } => error.scope(),
            RefCellStreamError::Borrow => ErrorScope::Unrecoverable
        }
    }
}

impl ScopedError for RefCellStreamBorrowError {
    #[inline]
    fn scope(&self) -> ErrorScope {
        ErrorScope::Unrecoverable
    }
}

impl<Inner> RecoverableError for RefCellStreamError<Inner>
where
    Inner: RecoverableError
{
    type Completable = Inner::Completable;
    type Permanent = RefCellStreamError<Inner::Permanent>;

    fn split(self) -> (Option<Self::Completable>, Option<Self::Permanent>) {
        match self {
            RefCellStreamError::Inner { error } => {
                let (completable, permanent) = error.split();

                (
                    completable,
                    permanent
                        .map(|err| RefCellStreamError::Inner { error: err })
                )
            }
            RefCellStreamError::Borrow => {
                (None, Some(RefCellStreamError::Borrow))
            }
        }
    }
}

impl Display for CompoundBatchID {
    fn fmt(
        &self,
        f: &mut Formatter<'_>
    ) -> Result<(), std::fmt::Error> {
        write!(f, "{}", self.0)
    }
}

impl<Inner> Display for RefCellStreamError<Inner>
where
    Inner: Display
{
    fn fmt(
        &self,
        f: &mut Formatter<'_>
    ) -> Result<(), std::fmt::Error> {
        match self {
            RefCellStreamError::Inner { error } => error.fmt(f),
            RefCellStreamError::Borrow => write!(f, "try_borrow failed")
        }
    }
}

impl Display for RefCellStreamBorrowError {
    fn fmt(
        &self,
        f: &mut Formatter<'_>
    ) -> Result<(), std::fmt::Error> {
        write!(f, "try_borrow failed")
    }
}

impl<Addr, ChannelID, Param> Display for StreamID<Addr, ChannelID, Param>
where
    Addr: Display,
    ChannelID: Display,
    Param: Display
{
    fn fmt(
        &self,
        f: &mut Formatter<'_>
    ) -> Result<(), Error> {
        write!(
            f,
            "{} over {} ({})",
            self.party_addr, self.channel, self.param
        )
    }
}

impl<Finish, Cancel> Display for StreamFinishCancel<Finish, Cancel>
where
    Finish: Display,
    Cancel: Display
{
    fn fmt(
        &self,
        f: &mut Formatter<'_>
    ) -> Result<(), Error> {
        match self {
            StreamFinishCancel::Finish { finish } => finish.fmt(f),
            StreamFinishCancel::Cancel { cancel } => cancel.fmt(f)
        }
    }
}
