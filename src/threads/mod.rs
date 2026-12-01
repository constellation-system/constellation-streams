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

//! Manager threads for various kinds of push and pull streams.
//!
//! This module and its submodules provide a generalized framework for
//! using the [`PushStream`](crate::stream::PushStream) and
//! [`PullStream`](crate::stream::PullStream) APIs.
//!
//! # Push Modes
//!
//! Push modes implement the [`PushMode`] trait, and provide a common
//! interface for sending messages that abstracts away the detail of
//! using the [`PushStream`](crate::stream::PushStream) API.  These
//! implementations provide an interface that collects messages from a
//! [`SharedMsgs`](constellation_common::net::SharedMsgs) or
//! [`PrivateMsgs`](constellation_common::net::PrivateMsgs) instance
//! and then manages creating and sending batches.
//!
//! There are four specific implementations that form a "quad" with
//! "shared" vs. "private" and "datagram" vs. "large object"
//! dimensions:
//!
//! - [`PrivateDatagramPushMode`](crate::threads::private::PrivateDatagramPushMode): A [`PushStreamPrivate`](crate::stream::PushStreamPrivate)-based
//! implementation that sends single datagrams.
//!
//! - [`PrivateLargeObjPushMode`](crate::threads::private::PrivateLargeObjPushMode): A [`PushStreamPrivate`](crate::stream::PushStreamPrivate)-based
//! implementation that uses [`LargeObjProto`].
//!
//! - [`SharedDatagramPushMode`](crate::threads::shared::SharedDatagramPushMode): A [`PushStreamShared`](crate::stream::PushStreamShared)-based
//! implementation that sends single datagrams.
//!
//! - [`SharedLargeObjPushMode`](crate::threads::shared::SharedLargeObjPushMode): A [`PushStreamShared`](crate::stream::PushStreamShared)-based
//! implementation that uses [`LargeObjProto`].
//!
//! # Manager Threads
//!
//! Manager threads are top-level [`mio`]-based threads that
//! completely manage sending and receiving using the streams API.
//! There are two implementations:
//!
//! - [`poll`]: A thread that manages communications with a fixed set
//!   of counterparties, proactively contacting them and rejecting
//!   incoming communications from any unknown counterparty.
//!
//! - [`dispatch`]: A thread that manages dynamic dispatch, creating
//!   sessions for each counterparty and assigning incoming sessions
//!   appropriately.

use std::collections::BinaryHeap;
use std::collections::HashSet;
use std::fmt::Display;
use std::io::Error;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

use constellation_common::error::RecoverableError;
use constellation_common::error::ScopedError;
use constellation_common::error::WithMutexPoison;
use constellation_common::hashid::HashAlgo;
use constellation_common::retry::RetryIndefResult;
use constellation_common::retry::RetryWhen;
use constellation_common::retry::next_retry;
use constellation_common::retry::next_retry_definite;
use log::error;
use mio::Poll;
use mio::Registry;
use mio::Token;

use crate::large_obj::FragsOrOffer;
use crate::large_obj::LargeObjID;
use crate::large_obj::LargeObjProto;
use crate::large_obj::LargeObjProtoTypes;
use crate::large_obj::LargeObjPushError;
use crate::large_obj::LargeObjPushRetry;
use crate::stream::LargeObjOfferStream;
use crate::stream::Parties;
use crate::stream::PullStreamsOutput;
use crate::stream::PushStreamReportError;

pub mod dispatch;
pub mod poll;
pub mod private;
pub mod shared;
#[doc(hidden)]
pub mod test;
pub mod types;

/// Abstraction for use of the
/// [`PushStream`](crate::stream::PushStream) API to send messages
/// from a [`SharedMsgs`](constellation_common::net::SharedMsgs) or
/// [`PrivateMsgs`](constellation_common::net::PrivateMsgs) instance.
///
/// This represents an abstraction that manages all aspects of the use
/// of the [`PushStream`](crate::stream::PushStream) API, including
/// creation of batches, adding messages, and finishing or cancelling
/// batches.  Users of this abstraction need only provide a message
/// mailbox and a stream to each of the functions; the rest is handled
/// internally.
///
/// # Type Parameters
///
/// - `Stream`: Type of [`PushStream`](crate::stream::PushStream) to
///   use for sending.
///
/// - `Msgs`: Type of message mailbox to use for obtaining messages.
///   This should implement the
///   [`SharedMsgs`](constellation_common::net::SharedMsgs) or
///   [`PrivateMsgs`](constellation_common::net::PrivateMsgs) trait,
///   depending on the `Stream` type.
///
/// - `Ctx`: Type of contexts.
pub trait PushMode<Stream, Msgs, Ctx>: Sized
where
    Stream: PullStreamsOutput {
    /// Type of errors that can occur in a call to
    /// [`send_from_outbound`](PushMode::send_from_outbound).
    type SendError: Display + ScopedError;
    /// Type of errors that can occur in a call to
    /// [`retry_pending`](PushMode::retry_pending).
    type RetryError: Display + ScopedError;
    /// Type of errors that can occur in a call to
    /// [`retry_indefs`](PushMode::retry_indefs).
    type RetryIndefError: Display + ScopedError;

    /// Collect outbound messages and attempt to send them.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `msgs`: The outbound message mailbox.
    ///
    /// - `sttream`: The stream to use to send.
    ///
    /// - `live`: The set of [`Token`]s for streams that are available
    ///   for sending.
    fn send_from_outbound(
        &mut self,
        ctx: &mut Ctx,
        msgs: &mut Msgs,
        stream: &mut Stream,
        live: &HashSet<Token>
    ) -> (
        Result<PushModeResult, Self::SendError>,
        Option<Vec<Stream::PullStreams>>
    );

    /// Try any pending sends that had a
    /// [`Retry`](RetryIndefResult::Retry) somewhere in the process.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `msgs`: The outbound message mailbox.
    ///
    /// - `sttream`: The stream to use to send.
    ///
    /// - `live`: The set of [`Token`]s for streams that are available
    ///   for sending.
    ///
    /// - `now`: The timestamp to use to determine present time.
    fn retry_pending(
        &mut self,
        ctx: &mut Ctx,
        msgs: &mut Msgs,
        stream: &mut Stream,
        live: &HashSet<Token>,
        now: Instant
    ) -> (
        Result<PushModeResult, Self::SendError>,
        Option<Vec<Stream::PullStreams>>
    );

    /// Try any pending sends that had a completable error somewhere
    /// in the process.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `msgs`: The outbound message mailbox.
    ///
    /// - `sttream`: The stream to use to send.
    ///
    /// - `live`: The set of [`Token`]s for streams that are available
    ///   for sending.
    fn complete_pending(
        &mut self,
        ctx: &mut Ctx,
        msgs: &mut Msgs,
        stream: &mut Stream,
        live: &HashSet<Token>
    ) -> (
        Result<PushModeResult, Self::SendError>,
        Option<Vec<Stream::PullStreams>>
    );

    /// Try any pending sends that had an
    /// [`Indef`](RetryIndefResult::Indef) somewhere in the process.
    ///
    /// This almost always happens as a result of not having available
    /// streams on a
    /// [`StreamSelector`](crate::select::StreamSelector).  This
    /// should be called whenever the set of available streams has
    /// changed.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `msgs`: The outbound message mailbox.
    ///
    /// - `sttream`: The stream to use to send.
    ///
    /// - `live`: The set of [`Token`]s for streams that are available
    ///   for sending.
    ///
    /// - `now`: The timestamp to use to determine present time.
    fn retry_indefs(
        &mut self,
        ctx: &mut Ctx,
        msgs: &mut Msgs,
        stream: &mut Stream
    ) -> (
        Result<PushModeResult, Self::SendError>,
        Option<Vec<Stream::PullStreams>>
    );
}

/// Trait for contexts, for obtaining the counterparty ID representing
/// this node.
///
/// # Type Parameters
///
/// - `Party`: Type of counterparty IDs.
pub trait SelfPartyCtx<Party> {
    /// Get the counterparty ID representing this node.
    fn self_party(&self) -> Option<&Party>;
}

/// Trait for contexts, for obtaining the [`mio`] [`Registry`] for this
/// thread.
pub trait RegistryCtx {
    /// Get the [`mio`] [`Registry`] for this thread.
    fn registry(&self) -> &Registry;
}

/// Trait for contexts, for allocating and deallocating [`Token`]s.
pub trait TokensCtx {
    /// Allocate a [Token].
    fn token(&mut self) -> Token;

    /// Release a [Token] from use.
    ///
    /// # Parameters
    ///
    /// - `token`: Token to release.
    fn free_token(
        &mut self,
        token: Token
    );
}

/// A context implemantion used by manager threads, providing
/// [`RegistryCtx`] and [`TokensCtx`].
pub struct ThreadInnerCtx<Ctx> {
    tokens: Tokens,
    poll: Poll,
    ctx: Ctx
}

/// Result from [`PushMode`] operations.
///
/// This records times for the next operations, and whether there are
/// any operations that need to be completed.
#[derive(Clone, Eq, Hash, PartialEq)]
pub struct PushModeResult {
    next_outbound: Option<Instant>,
    next_retry: Option<Instant>,
    has_completes: bool
}

/// Allocator for [`Token`]s.
pub struct Tokens {
    /// Current count for generating new tokens.
    curr: usize,
    /// Binary heap of freed tokens.
    freed: BinaryHeap<Token>
}

/// Wrapper that adds [`TokensCtx`] to some context.
pub struct WithTokens<T> {
    tokens: Tokens,
    inner: T
}

/// Saved state of a [`LargeObjProto`] send.
pub(crate) enum LargeObjEntry<Stream, H, Ctx>
where
    Stream: LargeObjOfferStream<H::HashID, Ctx>,
    H: Clone + HashAlgo {
    PushFrags {
        id: LargeObjID,
        retry: Stream::PushFragRetry
    },
    PushOffer {
        hash: H::HashID,
        retry: Stream::PushOfferRetry
    }
}

impl<Ctx> TokensCtx for ThreadInnerCtx<Ctx> {
    #[inline]
    fn token(&mut self) -> Token {
        self.tokens.token()
    }

    #[inline]
    fn free_token(
        &mut self,
        token: Token
    ) {
        self.tokens.free_token(token)
    }
}

impl<Ctx> RegistryCtx for ThreadInnerCtx<Ctx> {
    #[inline]
    fn registry(&self) -> &Registry {
        self.poll.registry()
    }
}

impl<Ctx> ThreadInnerCtx<Ctx> {
    /// Create a new `ThreadInnerCtx`.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The inner context.
    pub(crate) fn new(ctx: Ctx) -> Result<Self, Error> {
        let poll = Poll::new()?;

        Ok(ThreadInnerCtx {
            tokens: Tokens::new(),
            poll: poll,
            ctx: ctx
        })
    }

    /// Get the [`mio`] [`Poll`]er.
    #[inline]
    pub(crate) fn poll(&mut self) -> &mut Poll {
        &mut self.poll
    }

    /// Get a reference to the inner context.
    #[inline]
    pub fn inner(&self) -> &Ctx {
        &self.ctx
    }

    /// Get a mutable reference to the inner context.
    #[inline]
    pub fn inner_mut(&mut self) -> &mut Ctx {
        &mut self.ctx
    }
}

impl Default for PushModeResult {
    #[inline]
    fn default() -> Self {
        PushModeResult {
            next_outbound: None,
            next_retry: None,
            has_completes: false
        }
    }
}

impl PushModeResult {
    /// Create a `PushModeResult` from its components.
    ///
    /// # Parameters
    ///
    /// - `next_outbound`: The time of the next regular send.
    ///
    /// - `next_retry`: Time at which to retry stalled sends.
    ///
    /// - `has_completes`: Whether or not there are completable errors
    ///   that need to be retried.
    #[inline]
    pub(crate) fn new(
        next_outbound: Option<Instant>,
        next_retry: Option<Instant>,
        has_completes: bool
    ) -> Self {
        PushModeResult {
            next_outbound: next_outbound,
            next_retry: next_retry,
            has_completes: has_completes
        }
    }

    /// Create a `PushModeResult` from the next retry time.
    ///
    /// # Parameters
    ///
    /// - `next_retry`: Time at which to retry stalled sends.
    #[inline]
    pub(crate) fn from_next_retry(next_retry: Instant) -> Self {
        PushModeResult {
            next_outbound: None,
            next_retry: Some(next_retry),
            has_completes: false
        }
    }

    /// Get the next time to send outbound messages.
    ///
    /// This indicates when next to call
    /// [`send_from_outbound`](PushMode::send_from_outbound).
    #[inline]
    pub fn next_outbound(&self) -> Option<Instant> {
        self.next_outbound
    }

    /// Get the next time to retry sending messages.
    ///
    /// This indicates when next to call
    /// [`retry_pending`](PushMode::retry_pending).
    #[inline]
    pub fn retry_pending(&self) -> Option<Instant> {
        self.next_retry
    }

    /// Indicate whether there are sends that need to be completed.
    ///
    /// This indicates whether
    /// [`complete_pending`](PushMode::complete_pending) needs to be
    /// called after the next wait.
    #[inline]
    pub fn has_completes(&self) -> bool {
        self.has_completes
    }

    /// Get the next time to send outbound messages and clear the
    /// internal state for this time.
    ///
    /// Subsequent call to this or
    /// [`next_outbound`](PushModeResult::next_outbound) will return
    /// `None`.
    #[inline]
    pub fn take_next_outbound(&mut self) -> Option<Instant> {
        self.next_outbound.take()
    }

    /// Get the next time to retry stalled messages and clear the
    /// internal state for this time.
    ///
    /// Subsequent call to this or
    /// [`retry_pending`](PushModeResult::retry_pending) will return `None`.
    #[inline]
    pub fn take_retry_pending(&mut self) -> Option<Instant> {
        self.next_retry.take()
    }

    /// Get whether there are sends that need to be completed, and
    /// clear the internal state.
    ///
    /// Subsequent call to this or
    /// [`has_completes`](PushModeResult::has_completes) will return `None`.
    #[inline]
    pub fn take_has_completes(&mut self) -> bool {
        let out = self.has_completes;

        self.has_completes = false;

        out
    }

    /// Merge the internal state for when to next send outbound
    /// messages with a new time.
    ///
    /// This will set the internal state to the earliest non-`None`
    /// time of its present value and `next`.
    ///
    /// # Parameters
    ///
    /// - `next`: The time with which to merge.
    #[inline]
    pub fn merge_next_outbound(
        &mut self,
        next: &Option<Instant>
    ) {
        self.next_outbound = next_retry(&self.next_outbound, next)
    }

    /// Merge the internal state for when to next send outbound
    /// messages with a new time.
    ///
    /// This will set the internal state to the earliest non-`None`
    /// time of its present value and `next`.
    ///
    /// # Parameters
    ///
    /// - `next`: The time with which to merge.
    #[inline]
    pub fn merge_next_outbound_definite(
        &mut self,
        next: &Instant
    ) {
        self.next_outbound =
            Some(next_retry_definite(&self.next_outbound, next))
    }

    /// Merge the internal state for when to next retry stalled sends
    /// with a new time.
    ///
    /// This will set the internal state to the earliest non-`None`
    /// time of its present value and `next`.
    ///
    /// # Parameters
    ///
    /// - `next`: The time with which to merge.
    #[inline]
    pub fn merge_next_retry(
        &mut self,
        next: &Option<Instant>
    ) {
        self.next_retry = next_retry(&self.next_retry, next)
    }

    /// Merge the internal state for when to next retry stalled sends
    /// with a new time.
    ///
    /// This will set the internal state to the earliest non-`None`
    /// time of its present value and `next`.
    ///
    /// # Parameters
    ///
    /// - `next`: The time with which to merge.
    #[inline]
    pub fn merge_next_retry_definite(
        &mut self,
        next: &Instant
    ) {
        self.next_retry = Some(next_retry_definite(&self.next_retry, next))
    }

    /// Merge the internal state for whether there are sends that need
    /// to be completed with another.
    ///
    /// This will set the internal state `true` if the present value
    /// or `has_completes` is `true`.
    ///
    /// # Parameters
    ///
    /// - `has_completes`: The state with which to merge.
    #[inline]
    pub fn merge_has_completes(
        &mut self,
        has_completes: bool
    ) {
        self.has_completes |= has_completes
    }

    /// Set the internal state for whether there are sends that need
    /// to be completed.
    ///
    /// # Parameters
    ///
    /// - `has_completes`: The new value of the internal state.
    #[inline]
    pub fn set_has_completes(&mut self) {
        self.has_completes = true
    }

    /// Merge the internal states of this `PushModeRetry` with another.
    ///
    /// # Parameters
    ///
    /// - `other`: The state with which to merge.
    #[inline]
    pub fn merge(
        &mut self,
        other: Self
    ) {
        self.merge_next_outbound(&other.next_outbound);
        self.merge_next_retry(&other.next_retry);
        self.merge_has_completes(other.has_completes);
    }
}

impl<Stream, H, Ctx> RetryWhen for LargeObjEntry<Stream, H, Ctx>
where
    Stream: LargeObjOfferStream<H::HashID, Ctx>,
    H: Clone + HashAlgo
{
    fn when(&self) -> Instant {
        match self {
            LargeObjEntry::PushFrags { retry, .. } => retry.when(),
            LargeObjEntry::PushOffer { retry, .. } => retry.when()
        }
    }
}

impl<T> WithTokens<T> {
    #[inline]
    pub fn new(inner: T) -> Self {
        WithTokens {
            tokens: Tokens::default(),
            inner: inner
        }
    }

    #[inline]
    pub fn inner(&self) -> &T {
        &self.inner
    }

    #[inline]
    pub fn inner_mut(&mut self) -> &mut T {
        &mut self.inner
    }
}

impl<T> TokensCtx for WithTokens<T> {
    #[inline]
    fn token(&mut self) -> Token {
        self.tokens.token()
    }

    #[inline]
    fn free_token(
        &mut self,
        token: Token
    ) {
        self.tokens.free_token(token)
    }
}

impl Default for Tokens {
    #[inline]
    fn default() -> Tokens {
        Tokens {
            freed: BinaryHeap::new(),
            curr: 0
        }
    }
}

impl Tokens {
    /// Create a new `Tokens`.
    #[inline]
    pub fn new() -> Tokens {
        Tokens::default()
    }

    /// Create a new `Tokens` with a size hint.
    #[inline]
    pub fn with_capacity(hint: usize) -> Tokens {
        Tokens {
            freed: BinaryHeap::with_capacity(hint),
            curr: 0
        }
    }
}

impl<T> SelfPartyCtx<T> for () {
    #[inline]
    fn self_party(&self) -> Option<&T> {
        None
    }
}

impl TokensCtx for Tokens {
    fn token(&mut self) -> Token {
        if let Some(out) = self.freed.pop() {
            out
        } else {
            let out = self.curr;

            self.curr += 1;

            Token(out)
        }
    }

    #[inline]
    fn free_token(
        &mut self,
        token: Token
    ) {
        if token.0 + 1 == self.curr {
            self.curr -= 1;

            // Clear out any tokens that can be merged back into curr.
            while self
                .freed
                .peek()
                .is_some_and(|head| head.0 + 1 == self.curr)
            {
                self.curr -= 1;

                // Smoke-check
                match self.freed.pop() {
                    Some(head) => {
                        if head.0 + 1 != self.curr {
                            error!(target: "tokens",
                               "wrong result for pop from freed")
                        }
                    }
                    None => {
                        error!(target: "tokens",
                               "pop from freed should not be None")
                    }
                }
            }
        } else {
            self.freed.push(token)
        }
    }
}

impl<Stream, H, Ctx> LargeObjEntry<Stream, H, Ctx>
where
    Stream: LargeObjOfferStream<H::HashID, Ctx>
        + PushStreamReportError<
            <Stream::PushFragError as RecoverableError>::Permanent
        > + PushStreamReportError<
            <Stream::PushOfferError as RecoverableError>::Permanent
        >,
    H: Clone + HashAlgo,
    H::HashID: Clone
{
    /// Execute this saved action.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `stream`: The stream to use for sending.
    ///
    /// - `proto`: The [`LargeObjProto`] instance to use.
    pub(crate) fn exec<InMsg, OutMsg, PartyID, Types>(
        self,
        ctx: &mut Ctx,
        stream: &mut Stream,
        proto: &mut Arc<
            Mutex<LargeObjProto<InMsg, OutMsg, PartyID, Stream::Frags, Types>>
        >
    ) -> (
        Result<
            RetryIndefResult<
                (Option<Instant>, Stream::Parties),
                Self,
                Parties<Stream::Parties>
            >,
            WithMutexPoison<
                LargeObjPushError<
                    H::HashID,
                    Stream::PushFragError,
                    Stream::PushOfferError
                >
            >
        >,
        Option<Stream::PullStreams>
    )
    where
        Types: LargeObjProtoTypes<InMsg, OutMsg, Hash = H, HashID = H::HashID>,
        PartyID: Clone {
        match self {
            LargeObjEntry::PushFrags { id, retry } => match proto.lock() {
                Ok(mut guard) => {
                    match guard.retry_push_frags(ctx, stream, id.clone(), retry)
                    {
                        (Ok(res), chans) => (
                            Ok(res.map_retry(|retry| {
                                LargeObjEntry::PushFrags {
                                    retry: retry,
                                    id: id
                                }
                            })),
                            chans
                        ),
                        (Err(err), chans) => {
                            (Err(WithMutexPoison::Inner { err: err }), chans)
                        }
                    }
                }
                Err(_) => (Err(WithMutexPoison::MutexPoison), None)
            },
            LargeObjEntry::PushOffer { hash, retry } => match proto.lock() {
                Ok(mut guard) => match guard.retry_push_offer(
                    ctx,
                    stream,
                    hash.clone(),
                    retry
                ) {
                    (Ok(res), chans) => (
                        Ok(res.map_retry(|retry| LargeObjEntry::PushOffer {
                            retry: retry,
                            hash: hash
                        })),
                        chans
                    ),
                    (Err(err), chans) => {
                        (Err(WithMutexPoison::Inner { err: err }), chans)
                    }
                },
                Err(_) => (Err(WithMutexPoison::MutexPoison), None)
            }
        }
    }

    /// Retry a send that failed with a completable error.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `stream`: The stream to use for sending.
    ///
    /// - `proto`: The [`LargeObjProto`] instance to use.
    ///
    /// - `err`: The completable error that occurred.
    pub(crate) fn complete_send<InMsg, OutMsg, PartyID, Types>(
        ctx: &mut Ctx,
        stream: &mut Stream,
        proto: &mut Arc<
            Mutex<LargeObjProto<InMsg, OutMsg, PartyID, Stream::Frags, Types>>
        >,
        err: FragsOrOffer<
            H::HashID,
            <Stream::PushFragError as RecoverableError>::Completable,
            <Stream::PushOfferError as RecoverableError>::Completable
        >
    ) -> (
        Result<
            RetryIndefResult<
                (Option<Instant>, Option<Stream::Parties>),
                Self,
                Parties<Stream::Parties>
            >,
            WithMutexPoison<
                LargeObjPushError<
                    H::HashID,
                    Stream::PushFragError,
                    Stream::PushOfferError
                >
            >
        >,
        Option<Stream::PullStreams>
    )
    where
        Types: LargeObjProtoTypes<InMsg, OutMsg, Hash = H, HashID = H::HashID>,
        PartyID: Clone {
        match err {
            FragsOrOffer::Frags { err, id } => match proto.lock() {
                Ok(mut guard) => match guard.complete_push_frags(
                    ctx,
                    stream,
                    id.clone(),
                    err
                ) {
                    (Ok(res), chans) => (
                        Ok(res
                            .map(|(when, parties)| (when, Some(parties)))
                            .map_retry(|retry| LargeObjEntry::PushFrags {
                                retry: retry,
                                id: id
                            })),
                        chans
                    ),
                    (Err(err), chans) => {
                        (Err(WithMutexPoison::Inner { err: err }), chans)
                    }
                },
                Err(_) => (Err(WithMutexPoison::MutexPoison), None)
            },
            FragsOrOffer::Offer { err, hash } => match proto.lock() {
                Ok(mut guard) => match guard.complete_push_offer(
                    ctx,
                    stream,
                    hash.clone(),
                    err
                ) {
                    (Ok(res), chans) => (
                        Ok(res
                            .map(|(when, parties)| (when, Some(parties)))
                            .map_retry(|retry| LargeObjEntry::PushOffer {
                                retry: retry,
                                hash: hash
                            })),
                        chans
                    ),
                    (Err(err), chans) => {
                        (Err(WithMutexPoison::Inner { err: err }), chans)
                    }
                },
                Err(_) => (Err(WithMutexPoison::MutexPoison), None)
            }
        }
    }

    /// Try sending messages, producing a `LargeObjEntry` if a retry
    /// is needed or completable error occurs.
    ///
    /// # Parameters
    ///
    /// - `ctx`: The context.
    ///
    /// - `stream`: The stream to use for sending.
    ///
    /// - `proto`: The [`LargeObjProto`] instance to use.
    pub(crate) fn try_send<InMsg, OutMsg, PartyID, Types>(
        ctx: &mut Ctx,
        stream: &mut Stream,
        proto: &mut Arc<
            Mutex<LargeObjProto<InMsg, OutMsg, PartyID, Stream::Frags, Types>>
        >
    ) -> (
        Result<
            RetryIndefResult<
                (Option<Instant>, Option<Stream::Parties>),
                Self,
                Parties<Stream::Parties>
            >,
            WithMutexPoison<
                LargeObjPushError<
                    H::HashID,
                    Stream::PushFragError,
                    Stream::PushOfferError
                >
            >
        >,
        Option<Stream::PullStreams>
    )
    where
        Types: LargeObjProtoTypes<InMsg, OutMsg, Hash = H, HashID = H::HashID>,
        PartyID: Clone {
        match proto.lock() {
            Ok(mut guard) => {
                match guard.try_push(ctx, stream, Instant::now()) {
                    (Ok(res), chans) => (
                        Ok(res
                            .map(|(when, parties)| (when, Some(parties)))
                            .flat_map_retry(|retry| match retry {
                                LargeObjPushRetry::Frags { retry, id } => {
                                    RetryIndefResult::Retry(
                                        LargeObjEntry::PushFrags {
                                            retry: retry,
                                            id: id
                                        }
                                    )
                                }
                                LargeObjPushRetry::Offer { retry, hash } => {
                                    RetryIndefResult::Retry(
                                        LargeObjEntry::PushOffer {
                                            retry: retry,
                                            hash: hash
                                        }
                                    )
                                }
                                LargeObjPushRetry::Retry { when } => {
                                    RetryIndefResult::Success((
                                        Some(when),
                                        None
                                    ))
                                }
                            })),
                        chans
                    ),
                    (Err(err), chans) => {
                        (Err(WithMutexPoison::Inner { err: err }), chans)
                    }
                }
            }
            Err(_) => (Err(WithMutexPoison::MutexPoison), None)
        }
    }
}
