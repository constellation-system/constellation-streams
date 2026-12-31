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

//! Type traits for manager threads.
//!
//! This module defines a number of type traits for dealing with the
//! large number of type parameters and complex relationships among
//! them that occur in the [`PushMode`]s and manager threads.

use std::convert::Infallible;
use std::fmt::Debug;
use std::fmt::Display;
use std::hash::Hash;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

use constellation_auth::authn::AuthNMsgRecv;
use constellation_auth::authn::AuthNed;
use constellation_auth::authn::MsgAuthN;
use constellation_auth::authn::MsgAuthNTypes;
use constellation_common::config::Create;
use constellation_common::config::CreateWithParam;
use constellation_common::error::RecoverableError;
use constellation_common::error::ScopedError;
use constellation_common::error::WithMutexPoison;
use constellation_common::hashid::HashAlgo;
use constellation_common::hashid::HashID;
use constellation_common::net::PrivateMsgs;
use constellation_common::net::SharedMsgs;
use constellation_common::retry::RetryIndefResult;
use constellation_common::retry::RetryResult;
use constellation_common::retry::RetryWhen;
use constellation_common::sched::DenseItemID;
use serde::Deserialize;
use serde::Serialize;

use crate::addrs::Addrs;
use crate::addrs::AddrsCreate;
use crate::channels::ChannelParam;
use crate::channels::Channels;
use crate::channels::ChannelsListen;
use crate::channels::ChannelsShutdown;
use crate::config::PartyConfig;
use crate::config::PrivateDatagramModeConfig;
use crate::config::PrivateLargeObjModeConfig;
use crate::config::SharedDatagramModeConfig;
use crate::config::SharedLargeObjModeConfig;
use crate::config::StreamMulticasterConfig;
use crate::error::CompoundBatchError;
use crate::error::ErrorReportInfo;
use crate::error::ErrorSet;
use crate::error::SelectionsError;
use crate::frags::Frags;
use crate::large_obj::LargeObjMsg;
use crate::large_obj::LargeObjProto;
use crate::large_obj::LargeObjProtoTypes;
use crate::large_obj::LargeObjRecvError;
use crate::multicast::MulticastStreamIdx;
use crate::multicast::StreamMulticastPullStreams;
use crate::multicast::StreamMulticaster;
use crate::multicast::StreamMulticasterFrags;
use crate::multicast::StreamMulticasterSelections;
use crate::multicast::StreamMulticasterStartError;
use crate::select::ConnChannelID;
use crate::select::SelectedPullStreams;
use crate::select::SelectorBatchError;
use crate::select::SelectorBatchSelectError;
use crate::select::SelectorSelections;
use crate::select::StreamSelector;
use crate::select::StreamSelectorBatch;
use crate::select::StreamSelectorCreateError;
use crate::select::StreamSelectorSelectRefreshError;
use crate::select::ThreadedStreamSelectorError;
use crate::select::dispatch::DispatchSelector;
use crate::select::dispatch::DispatchSelectorRefreshError;
use crate::select::dispatch::DispatchSelectorSelectError;
use crate::stream::CompoundBatchID;
use crate::stream::LargeObjOfferStream;
use crate::stream::LargeObjStream;
use crate::stream::NullPullStreams;
use crate::stream::PullStream;
use crate::stream::PullStreamsOutput;
use crate::stream::PushStream;
use crate::stream::PushStreamAdd;
use crate::stream::PushStreamParties;
use crate::stream::PushStreamPartyID;
use crate::stream::PushStreamPrivate;
use crate::stream::PushStreamReportBatchError;
use crate::stream::PushStreamReportError;
use crate::stream::PushStreamShared;
use crate::stream::StreamFinishCancel;
use crate::stream::StreamID;
use crate::stream::StreamRefresh;
use crate::stream::StreamReporter;
use crate::stream::StreamShutdown;
use crate::threads::PushMode;
use crate::threads::ThreadInnerCtx;
use crate::threads::dispatch::DispatchThreadCtx;
use crate::threads::poll::PollThreadCtx;
use crate::threads::private::PrivateDatagramPushMode;
use crate::threads::private::PrivateLargeObjPushMode;
use crate::threads::shared::SharedDatagramPushMode;
use crate::threads::shared::SharedLargeObjPushMode;

/// Type trait for [`PrivateLargeObjPushMode`].
pub trait PrivateLargeObjPushModeTypes<Ctx> {
    /// Type of [`Frags`] instance used for managing data fragments.
    type Frags: Frags;
    /// Type of batch IDs.
    type BatchID: Clone + Debug + Display;
    /// Type of hash values produced by
    /// [`Hash`](PrivateLargeObjPushModeTypes::Hash).
    type HashID: Clone + Debug + Display + Hash + HashID + Eq;
    /// Hash algorithm to use.
    type Hash: Clone + HashAlgo<HashID = Self::HashID>;
    /// Type of completable errors in
    /// [`AddError`](PrivateLargeObjPushModeTypes::AddError).
    type AddErrorCompletable: ScopedError;
    /// Type of errors that can occur adding messages.
    type AddError: RecoverableError<Completable = Self::AddErrorCompletable>;
    /// Type of completable errors in
    /// [`CancelBatchError`](PrivateLargeObjPushModeTypes::CancelBatchError).
    type CancelBatchErrorCompletable: ScopedError;
    /// Type of errors that can occur cancelling a batch.
    type CancelBatchError: RecoverableError<
        Completable = Self::CancelBatchErrorCompletable
    >;
    /// Type of completable errors in
    /// [`FinishBatchError`](PrivateLargeObjPushModeTypes::FinishBatchError).
    type FinishBatchErrorCompletable: ScopedError;
    /// Type of errors that can occur finishing a batch.
    type FinishBatchError: RecoverableError<
        Completable = Self::FinishBatchErrorCompletable
    >;
    /// Type of completable errors in
    /// [`StartBatchError`](PrivateLargeObjPushModeTypes::StartBatchError).
    type StartBatchErrorCompletable: ScopedError;
    /// Type of errors that can occur starting a batch.
    type StartBatchError: RecoverableError<
        Completable = Self::StartBatchErrorCompletable
    >;
    /// Type of completable errors in
    /// [`PushFragError`](PrivateLargeObjPushModeTypes::PushFragError).
    type PushFragErrorCompletable: ScopedError;
    /// Type of errors that can occur pushing fragments.
    type PushFragError: RecoverableError<
        Completable = Self::PushFragErrorCompletable
    >;
    /// Type of completable errors in
    /// [`PushOfferError`](PrivateLargeObjPushModeTypes::PushOfferError).
    type PushOfferErrorCompletable: ScopedError;
    /// Type of errors that can occur pushing offers.
    type PushOfferError: RecoverableError<
        Completable = Self::PushOfferErrorCompletable
    >;
    /// Type of collections of [`PullStream`]s produced by
    /// [`PushStreamPrivate`] operations.
    type PullStreams;
    /// Type of stream flags used by [`PushStream`] operations.
    type StreamFlags: Default;
    /// Type of [`PushStream`] instance used to send messages.
    type Stream: PushStreamReportBatchError<
            <Self::FinishBatchError as RecoverableError>::Permanent,
            Self::BatchID
        > + PushStreamReportError<
            <Self::PushFragError as RecoverableError>::Permanent
        > + PushStreamReportError<
            <Self::PushOfferError as RecoverableError>::Permanent
        > + PushStreamReportError<
            <Self::StartBatchError as RecoverableError>::Permanent
        > + PushStreamReportBatchError<
            <Self::AddError as RecoverableError>::Permanent,
            Self::BatchID
        > + PushStreamPrivate<Ctx, StartBatchError = Self::StartBatchError>
        + PushStreamAdd<LargeObjMsg<Self::HashID>, Ctx, AddError = Self::AddError>
        + PullStreamsOutput<PullStreams = Self::PullStreams>
        + PushStream<
            Ctx,
            BatchID = Self::BatchID,
            StreamFlags = Self::StreamFlags,
            CancelBatchError = Self::CancelBatchError,
            FinishBatchError = Self::FinishBatchError
        > + LargeObjOfferStream<
            Self::HashID,
            Ctx,
            PushOfferError = Self::PushOfferError
        > + LargeObjStream<
            Ctx,
            Frags = Self::Frags,
            PushFragError = Self::PushFragError
        >;
}

/// Type trait for [`SharedLargeObjPushMode`].
pub trait SharedLargeObjPushModeTypes<Ctx> {
    /// Type of iterator over [PartyID](SharedLargeObjPushModeTypes::PartyID)s.
    type Parties: IntoIterator<Item = Self::PartyID>;
    /// Type of [`Frags`] instance used for managing data fragments.
    type Frags: Frags;
    /// Type of batch IDs.
    type BatchID: Clone + Debug + Display;
    /// Type of counterparty IDs.
    type PartyID: Clone + Debug + Display + From<usize> + Eq + Hash + Ord;
    /// Type of hash values produced by
    /// [`Hash`](SharedLargeObjPushModeTypes::Hash).
    type HashID: Clone + Debug + Display + Hash + HashID + Eq;
    /// Hash algorithm to use.
    type Hash: Clone + HashAlgo<HashID = Self::HashID>;
    /// Type of completable errors in
    /// [`AddError`](SharedLargeObjPushModeTypes::AddError).
    type AddErrorCompletable: ScopedError;
    /// Type of errors that can occur adding messages.
    type AddError: RecoverableError<Completable = Self::AddErrorCompletable>;
    /// Type of completable errors in
    /// [`CancelBatchError`](SharedLargeObjPushModeTypes::CancelBatchError).
    type CancelBatchErrorCompletable: ScopedError;
    /// Type of errors that can occur cancelling a batch.
    type CancelBatchError: RecoverableError<
        Completable = Self::CancelBatchErrorCompletable
    >;
    /// Type of completable errors in
    /// [`FinishBatchError`](SharedLargeObjPushModeTypes::FinishBatchError).
    type FinishBatchErrorCompletable: ScopedError;
    /// Type of errors that can occur finishing a batch.
    type FinishBatchError: RecoverableError<
        Completable = Self::FinishBatchErrorCompletable
    >;
    /// Type of completable errors in
    /// [`StartBatchError`](SharedLargeObjPushModeTypes::StartBatchError).
    type StartBatchErrorCompletable: ScopedError;
    /// Type of errors that can occur starting a batch.
    type StartBatchError: RecoverableError<
        Completable = Self::StartBatchErrorCompletable
    >;
    /// Type of completable errors in
    /// [`PushFragError`](SharedLargeObjPushModeTypes::PushFragError).
    type PushFragErrorCompletable: ScopedError;
    /// Type of errors that can occur pushing fragments.
    type PushFragError: RecoverableError<
        Completable = Self::PushFragErrorCompletable
    >;
    /// Type of completable errors in
    /// [`PushOfferError`](SharedLargeObjPushModeTypes::PushOfferError).
    type PushOfferErrorCompletable: ScopedError;
    /// Type of errors that can occur pushing offers.
    type PushOfferError: RecoverableError<
        Completable = Self::PushOfferErrorCompletable
    >;
    /// Type of iterator over
    /// [PartyID](SharedLargeObjPushModeTypes::PartyID)s used in
    /// [`Indef`](RetryIndefResult::Indef).
    type IndefParties: IntoIterator<Item = Self::PartyID>;
    /// Type of errors that can occur getting parties.
    type PartiesError: Debug + Display + ScopedError;
    /// Type of collections of [`PullStream`]s produced by
    /// [`PushStreamShared`] operations.
    type PullStreams;
    /// Type of stream flags used by [`PushStream`] operations.
    type StreamFlags: Default;
    /// Type of [`PushStream`] instance used to send messages.
    type Stream: PushStreamReportBatchError<
            <Self::FinishBatchError as RecoverableError>::Permanent,
            Self::BatchID
        > + PushStreamReportError<
            <Self::StartBatchError as RecoverableError>::Permanent
        > + PushStreamReportBatchError<
            <Self::AddError as RecoverableError>::Permanent,
            Self::BatchID
        > + PushStreamReportError<
            <Self::PushFragError as RecoverableError>::Permanent
        > + PushStreamReportError<
            <Self::PushOfferError as RecoverableError>::Permanent
        > + LargeObjStream<
            Ctx,
            Frags = Self::Frags,
            Parties = Self::Parties,
            PushFragError = Self::PushFragError
        > + LargeObjOfferStream<
            Self::HashID,
            Ctx,
            PushOfferError = Self::PushOfferError
        > + PushStreamShared<
            Ctx,
            IndefParties = Self::IndefParties,
            StartBatchError = Self::StartBatchError
        > + PushStreamPartyID<PartyID = Self::PartyID>
        + PushStreamParties<PartiesError = Self::PartiesError>
        + PushStreamAdd<LargeObjMsg<Self::HashID>, Ctx, AddError = Self::AddError>
        + PullStreamsOutput<PullStreams = Self::PullStreams>
        + PushStream<
            Ctx,
            BatchID = Self::BatchID,
            StreamFlags = Self::StreamFlags,
            CancelBatchError = Self::CancelBatchError,
            FinishBatchError = Self::FinishBatchError
        >;
}

/// Type trait for [`poll`](crate::threads::poll) threads.
pub trait PollThreadTypes<Ctx>
where
    Ctx: Send {
    /// Type of addresses.
    type Addr: Clone + Debug + Display + Eq + Hash;
    /// Type of channel parameters.
    type ChannelParam: Clone + Debug + Display + Eq + Hash;
    /// Type of channel IDs.
    type ChannelID: Clone + Debug + Display + Eq + Hash;
    /// Type of principals produced by [`MsgAuth`](PollThreadTypes::MsgAuth).
    ///
    /// This may differ from session principals.
    type MsgPrin: Clone + Display + Eq + Hash;
    /// Type of principals produced by session authentication.
    type SessionPrin: Display + Send;
    /// Type of authenticated low-level channels produced by session
    /// authentication.
    type AuthNChan: Clone
        + AuthNed<Self::SessionPrin>
        + PullStream<Self::Wrapper, PullError = Self::PullError>;
    /// Type of collections of [`PullStream`]s.
    type PullStreams: IntoIterator<
        Item = (
            StreamID<Self::Addr, Self::ChannelID, Self::ChannelParam>,
            Self::AuthNChan
        )
    >;
    /// Type of errors that can occur receiving messages.
    type PullError: Debug + Display + ScopedError;
    /// Type of retry information for refreshing streams.
    type RefreshRetry: RetryWhen;
    /// Type of completable errors in
    /// [`RefreshError`](PollThreadTypes::RefreshError).
    type RefreshCompletableError: ScopedError;
    /// Type of permanent errors in
    /// [`RefreshError`](PollThreadTypes::RefreshError).
    type RefreshPermanentError: Debug + Display + ScopedError;
    /// Type of errors that can occur refreshing streams.
    type RefreshError: RecoverableError<
            Completable = Self::RefreshCompletableError,
            Permanent = Self::RefreshPermanentError
        >;
    /// Type of configuration objects used for creating streams.
    type StreamConfig: Send;
    /// Type of errors that can occur creating streams.
    type StreamCreateError: Debug + Display;
    /// Type of [`PushStream`] instance used to send messages.
    type Stream: StreamRefresh<
            PollThreadCtx<Self::SessionPrin, Self::Chans, Ctx>,
            RefreshRetry = Self::RefreshRetry,
            RefreshError = Self::RefreshError
        > + StreamReporter<
            Self::SessionPrin,
            StreamID<Self::Addr, Self::ChannelID, Self::ChannelParam>,
            Self::AuthNChan
        > + StreamShutdown<
            Self::Chans,
            StreamID<Self::Addr, Self::ChannelID, Self::ChannelParam>,
            ThreadInnerCtx<Ctx>
        > + PullStreamsOutput<PullStreams = Self::PullStreams>
        + for<'a> CreateWithParam<
            &'a mut PollThreadCtx<Self::SessionPrin, Self::Chans, Ctx>,
            Config = Self::StreamConfig,
            CreateError = Self::StreamCreateError
        >;
    /// Type of inbound messages.
    type InMsg;
    /// Type of authenticated inbound messages produced by
    /// [`MsgAuth`](PollThreadTypes::MsgAuth).
    type AuthNMsg: AuthNed<Self::MsgPrin>;
    /// Type of enveloped inbound messages consumed by
    /// [`MsgAuth`](PollThreadTypes::MsgAuth).
    type Wrapper;
    /// Type of outbound message mailboxes.
    type Msgs: Send;
    /// Type of configuration object for creating
    /// [`Chans`](PollThreadTypes::Chans).
    type ChansConfig: Send;
    /// Type of errors that can occur creating
    /// [`Chans`](PollThreadTypes::Chans).
    type ChansCreateError: Debug + Display;
    /// Type of retry information for shutting down
    /// [`Chans`](PollThreadTypes::Chans).
    type ChanShutdownRetry: RetryWhen;
    /// Type of errors that can occur shutting down
    /// [`Chans`](PollThreadTypes::Chans).
    type ChanShutdownError: Debug + Display;
    /// Type of [`Channels`] instance used to manage low-level
    /// channels.
    type Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = Self::ChansConfig,
            CreateError = Self::ChansCreateError
        > + Channels<
            ThreadInnerCtx<Ctx>,
            Addr = Self::Addr,
            Param = Self::ChannelParam,
            Stream = Self::AuthNChan,
            ChannelID = Self::ChannelID
        > + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<
            ThreadInnerCtx<Ctx>,
            StreamShutdownError = Self::ChanShutdownError,
            StreamShutdownRetry = Self::ChanShutdownRetry
        >;
    /// Type of configuration objects for creating
    /// [`MsgAuth`](PollThreadTypes::MsgAuth).
    type MsgAuthConfig: Send;
    /// Type of message authenticator.
    type MsgAuth: Create<
            Config = Self::MsgAuthConfig,
            CreateError = Self::MsgAuthCreateError
        > + MsgAuthN<
            Self::InMsg,
            Self::Wrapper,
            Prin = Self::MsgPrin,
            AuthNMsg = Self::AuthNMsg,
            SessionPrin = Self::SessionPrin,
            Error = Self::MsgAuthError
        >;
    /// Type of errors that can occur creating
    /// [`MsgAuth`](PollThreadTypes::MsgAuth).
    type MsgAuthCreateError: Debug + Display;
    /// Type of errors that can occur authenticating messages.
    type MsgAuthError: Debug + Display + ScopedError;
    /// Type of errors that can occur receiving a message at the
    /// application layer
    type RecvError: Debug + Display + ScopedError;
    /// Type of [`AuthNMsgRecv`] used to receive messages at the
    /// application layer.
    type Recv: AuthNMsgRecv<Self::MsgPrin, Self::AuthNMsg, RecvError = Self::RecvError>
        + Send;
    /// Type of configuration objects for creating
    /// [`Mode`](PollThreadTypes::Mode).
    type ModeConfig: Send;
    /// Type of errors that can occur creating
    /// [`Mode`](PollThreadTypes::Mode).
    type ModeCreateError: Debug + Display;
    /// Type of [`PushMode`] instance used for sending messages.
    type Mode: PushMode<
            Self::Stream,
            Self::Msgs,
            PollThreadCtx<Self::SessionPrin, Self::Chans, Ctx>
        > + for<'a> CreateWithParam<
            &'a Self::Stream,
            Config = Self::ModeConfig,
            CreateError = Self::ModeCreateError
        >;
}

/// Base type trait for message and message authentication types for
/// [`dispatch`](crate::threads::dispatch).
pub trait DispatchInboundTypes {
    /// Type of inbound messages.
    type InMsg;
    /// Type of enveloped inbound messages consumed by
    /// [`MsgAuth`](DispatchInboundTypes::MsgAuth).
    type Wrapper;
    /// Type of outbound messages.
    type OutMsg;
    /// Type of principals produced by session authentication.
    type SessionPrin: Clone + Display + Eq + Hash;
    /// Type of principals produced by [`MsgAuth`](PollThreadTypes::MsgAuth).
    ///
    /// This may differ from session principals.
    type MsgPrin: Clone + Display + Eq + Hash;
    /// Type of authenticated inbound messages produced by
    /// [`MsgAuth`](PollThreadTypes::MsgAuth).
    type AuthNMsg: AuthNed<Self::MsgPrin>;
    /// Type of errors that can occur authenticating messages.
    type MsgAuthError: Debug + Display + ScopedError;
    /// Type of message authenticator.
    type MsgAuth: MsgAuthN<
            Self::InMsg,
            Self::Wrapper,
            Prin = Self::MsgPrin,
            SessionPrin = Self::SessionPrin,
            AuthNMsg = Self::AuthNMsg,
            Error = Self::MsgAuthError
        >;
}

/// Type trait for [`dispatch`](crate::threads::dispatch).
pub trait DispatchTypes<Ctx>: DispatchInboundTypes {
    /// Type of addresses.
    type Addr: Clone + Debug + Display + Eq + Hash;
    /// Type of channel parameters.
    type ChannelParam: Clone
        + Debug
        + Display
        + Eq
        + Hash
        + ChannelParam<Self::Addr>;
    /// Type of channel IDs.
    type ChannelID: Clone + Debug + Display + Eq + Hash;
    /// Type of errors that can occur receiving messages.
    type PullError: Debug + Display + ScopedError;
    /// Type of retry information for refreshing streams.
    type RefreshRetry: RetryWhen;
    /// Type of completable errors in
    /// [`RefreshError`](PollThreadTypes::RefreshError).
    type RefreshCompletableError: ScopedError;
    /// Type of permanent errors in
    /// [`RefreshError`](PollThreadTypes::RefreshError).
    type RefreshPermanentError: Debug + Display + ScopedError;
    /// Type of errors that can occur refreshing streams.
    type RefreshError: Debug
        + RecoverableError<
            Completable = Self::RefreshCompletableError,
            Permanent = Self::RefreshPermanentError
        >;
    /// Type of errors that can occur reporting streams.
    type ReportStreamError: Debug + Display + ScopedError;
    /// Type of [`PushStream`] instance used to send messages.
    type Stream: StreamRefresh<
            DispatchThreadCtx<Self::Chans, Ctx>,
            RefreshRetry = Self::RefreshRetry,
            RefreshError = Self::RefreshError
        > + StreamReporter<
            Self::SessionPrin,
            StreamID<Self::Addr, Self::ChannelID, Self::ChannelParam>,
            Self::AuthNChan,
            ReportStreamError = Self::ReportStreamError
        > + StreamShutdown<
            Self::Chans,
            StreamID<Self::Addr, Self::ChannelID, Self::ChannelParam>,
            ThreadInnerCtx<Ctx>
        > + PullStreamsOutput;
    /// Type of outbound message mailboxes.
    type Msgs: Send;
    /// Type of errors that can occur receiving a message at the
    /// application layer
    type RecvError: Debug + Display + ScopedError;
    /// Type of [`AuthNMsgRecv`] used to receive messages at the
    /// application layer.
    type Recv: AuthNMsgRecv<Self::MsgPrin, Self::AuthNMsg, RecvError = Self::RecvError>;
    /// Type of authenticated low-level channels produced by session
    /// authentication.
    type AuthNChan: Clone
        + AuthNed<Self::SessionPrin>
        + PullStream<Self::Wrapper, PullError = Self::PullError>;
    /// Type of configuration objects for creating
    /// [`Mode`](PollThreadTypes::Mode).
    type ModeConfig: Clone + Send;
    /// Type of errors that can occur creating
    /// [`Mode`](PollThreadTypes::Mode).
    type ModeCreateError: Debug + Display;
    /// Type of [`PushMode`] instance used for sending messages.
    type Mode: PushMode<Self::Stream, Self::Msgs, DispatchThreadCtx<Self::Chans, Ctx>>
        + for<'a> CreateWithParam<
            &'a Self::Stream,
            Config = Self::ModeConfig,
            CreateError = Self::ModeCreateError
        >;
    /// Type of configuration object for creating
    /// [`Chans`](PollThreadTypes::Chans).
    type ChansConfig: Send;
    /// Type of errors that can occur creating
    /// [`Chans`](PollThreadTypes::Chans).
    type ChansCreateError: Debug + Display;
    /// Type of retry information for shutting down
    /// [`Chans`](PollThreadTypes::Chans).
    type ChanShutdownRetry: RetryWhen;
    /// Type of errors that can occur shutting down
    /// [`Chans`](PollThreadTypes::Chans).
    type ChanShutdownError: Debug + Display;
    /// Type of [`Channels`] instance used to manage low-level
    /// channels.
    type Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = Self::ChansConfig,
            CreateError = Self::ChansCreateError
        > + Channels<
            ThreadInnerCtx<Ctx>,
            Addr = Self::Addr,
            Param = Self::ChannelParam,
            Stream = Self::AuthNChan,
            ChannelID = Self::ChannelID
        > + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<
            ThreadInnerCtx<Ctx>,
            StreamShutdownError = Self::ChanShutdownError,
            StreamShutdownRetry = Self::ChanShutdownRetry
        >;
}

/// Helper for implementing [`PrivateLargeObjPushModeTypes`] for
/// [`dispatch`](crate::threads::dispatch) threads that will use
/// [`DispatchSelector`].
///
/// This type contains no information, and provides an implementation
/// of [`PrivateLargeObjPushModeTypes`].  Its purpose is to reduce the
/// burden of implementing [`PrivateLargeObjPushModeTypes`] to
/// providing type parameters that satisfy the constraints.
///
/// # Type Parameters
///
/// - `Epochs`: ID generator for epochs.
///
/// - `H`: The [`HashAlgo`] to use.
///
/// - `Resolve`: The [`Addrs`] to use for resolution.
///
/// - `Ctx`: A context type that implements [`Channels`].
#[derive(Debug)]
pub struct DispatchLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Eq + Hash,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    resolve: PhantomData<Resolve>,
    epochs: PhantomData<Epochs>,
    ctx: PhantomData<Ctx>,
    hash: PhantomData<H>
}

/// Helper for implementing [`PrivateLargeObjPushModeTypes`] for
/// [`poll`](crate::threads::poll) threads that will use
/// [`StreamSelector`].
///
/// This type contains no information, and provides an implementation
/// of [`PrivateLargeObjPushModeTypes`].  Its purpose is to reduce the
/// burden of implementing [`PrivateLargeObjPushModeTypes`] to
/// providing type parameters that satisfy the constraints.
///
/// # Type Parameters
///
/// - `Epochs`: ID generator for epochs.
///
/// - `H`: The [`HashAlgo`] to use.
///
/// - `Resolve`: The [`Addrs`] instance to use for resolution.
///
/// - `Ctx`: A context type that implements [`Channels`].
#[derive(Debug)]
pub struct SelectorLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    resolve: PhantomData<Resolve>,
    epochs: PhantomData<Epochs>,
    ctx: PhantomData<Ctx>,
    hash: PhantomData<H>
}

/// Helper for implementing [`SharedLargeObjPushModeTypes`] for
/// [`poll`](crate::threads::poll) threads that will use
/// [`StreamMulticaster`].
///
/// This type contains no information, and provides an implementation
/// of [`SharedLargeObjPushModeTypes`].  Its purpose is to reduce the
/// burden of implementing [`SharedLargeObjPushModeTypes`] to
/// providing type parameters that satisfy the constraints.
///
/// # Type Parameters
///
/// - `Party`: Type of counterparty IDs.
///
/// - `Epochs`: ID generator for epochs.
///
/// - `H`: The [`HashAlgo`] to use.
///
/// - `Resolve`: The [`Addrs`] instance to use for resolution.
///
/// - `Ctx`: A context type that implements [`Channels`].
#[derive(Debug)]
pub struct MulticastLargeObjPushModeTypes<Party, Epochs, H, Resolve, Ctx>
where
    Party: Clone + Debug + Display + Eq + Hash,
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    resolve: PhantomData<Resolve>,
    epochs: PhantomData<Epochs>,
    party: PhantomData<Party>,
    ctx: PhantomData<Ctx>,
    hash: PhantomData<H>
}

/// Helper for implementing [`PollThreadTypes`] for
/// [`poll`](crate::threads::poll) threads that will use
/// [`StreamSelector`] with datagram messages.
///
/// This type contains no information, and provides an implementation
/// of [`PollThreadTypes`].  Its purpose is to reduce the burden of
/// implementing [`PollThreadTypes`] to providing type parameters that
/// satisfy the constraints.
///
/// # Type Parameters
///
/// - `InMsg`: Type of inbound messages.
///
/// - `OutMsg`: Type of outbound messages.
///
/// - `Wrapper`: Type of enveloped inbound messages consumed by `MsgAuth`.
///
/// - `MsgAuth`: Type of message authenticator.
///
/// - `Epochs`: ID generator for epochs.
///
/// - `Chans`: Type of [`Channels`] instance for managing low-level channels.
///
/// - `ChansConfig`: Type of configuration objects for creating `Chans`.
///
/// - `ChansCreateError`: Type of errors that can occur creating `Chans`.
///
/// - `Resolve`: The [`Addrs`] instance to use to for resolution.
///
/// - `Msgs`: Type of [`PrivateMsgs`] instance for generating messages.
///
/// - `Recv`: Type of [`AuthNMsgRecv`] instance for receiving messages.
///
/// - `Ctx`: A context type that implements [`Channels`].
#[derive(Debug)]
pub struct DatagramSelectorPollTypes<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send + Sync,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: Send {
    resolve: PhantomData<Resolve>,
    epochs: PhantomData<Epochs>,
    msgauth: PhantomData<MsgAuth>,
    wrapper: PhantomData<Wrapper>,
    outmsg: PhantomData<OutMsg>,
    inmsg: PhantomData<InMsg>,
    chans: PhantomData<Chans>,
    msgs: PhantomData<Msgs>,
    recv: PhantomData<Recv>,
    ctx: PhantomData<Ctx>
}

/// Helper for implementing [`PollThreadTypes`] for
/// [`poll`](crate::threads::poll) threads that will use
/// [`StreamSelector`] with large object messages.
///
/// This type contains no information, and provides an implementation
/// of [`PollThreadTypes`].  Its purpose is to reduce the burden of
/// implementing [`PollThreadTypes`] to providing type parameters that
/// satisfy the constraints.
///
/// # Type Parameters
///
/// - `InMsg`: Type of inbound messages.
///
/// - `OutMsg`: Type of outbound messages.
///
/// - `LargeObjWrapper`: Type of enveloped [`LargeObjProto`] messages consumed
///   by `LargeObjMsgAuth`.
///
/// - `LargeObjMsgAuth`: Type of message authenticator used for
///   [`LargeObjProto`] messages.  This is distinct from the application-layer
///   message authenticator.
///
/// - `Epochs`: ID generator for epochs.
///
/// - `Chans`: Type of [`Channels`] instance for managing low-level channels.
///
/// - `ChansConfig`: Type of configuration objects for creating `Chans`.
///
/// - `ChansCreateError`: Type of errors that can occur creating `Chans`.
///
/// - `Resolve`: The [`Addrs`] instance to use to for resolution.
///
/// - `Types`: [`LargeObjProtoTypes`] instance for the large object protocol.
///
/// - `Ctx`: A context type that implements [`Channels`].
#[derive(Debug)]
pub struct LargeObjSelectorPollTypes<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::SessionPrin: Send + Sync,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash {
    wrapper: PhantomData<LargeObjWrapper>,
    msgauth: PhantomData<LargeObjMsgAuth>,
    resolve: PhantomData<Resolve>,
    epochs: PhantomData<Epochs>,
    outmsg: PhantomData<OutMsg>,
    inmsg: PhantomData<InMsg>,
    chans: PhantomData<Chans>,
    types: PhantomData<Types>,
    ctx: PhantomData<Ctx>
}

/// Helper for implementing [`DispatchTypes`] for
/// [`poll`](crate::threads::poll) threads that will use
/// [`DispatchSelector`] with datagram messages.
///
/// This type contains no information, and provides an implementation
/// of [`DispatchTypes`].  Its purpose is to reduce the burden of
/// implementing [`DispatchTypes`] to providing type parameters that
/// satisfy the constraints.
///
/// # Type Parameters
///
/// - `InMsg`: Type of inbound messages.
///
/// - `OutMsg`: Type of outbound messages.
///
/// - `Wrapper`: Type of enveloped inbound messages consumed by `MsgAuth`.
///
/// - `MsgAuth`: Type of message authenticator.
///
/// - `Epochs`: ID generator for epochs.
///
/// - `Chans`: Type of [`Channels`] instance for managing low-level channels.
///
/// - `ChansConfig`: Type of configuration objects for creating `Chans`.
///
/// - `ChansCreateError`: Type of errors that can occur creating `Chans`.
///
/// - `Resolve`: The [`Addrs`] instance to use to for resolution.
///
/// - `Msgs`: Type of [`PrivateMsgs`] instance for generating messages.
///
/// - `Recv`: Type of [`AuthNMsgRecv`] instance for receiving messages.
///
/// - `Ctx`: A context type that implements [`Channels`].
#[derive(Debug)]
pub struct DatagramDispatchTypes<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Default + Debug + Display + Eq,
    OutMsg: Clone,
    MsgAuth: Clone + Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    ChansCreateError: Debug + Display,
    ChansConfig: Send,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<MsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>
    + PullStream<Wrapper>,
    Chans::Param: Clone + Debug + Display + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg>,
    Msgs: PrivateMsgs<OutMsg> + Send,
{
    resolve: PhantomData<Resolve>,
    epochs: PhantomData<Epochs>,
    msgauth: PhantomData<MsgAuth>,
    wrapper: PhantomData<Wrapper>,
    outmsg: PhantomData<OutMsg>,
    inmsg: PhantomData<InMsg>,
    chans: PhantomData<Chans>,
    msgs: PhantomData<Msgs>,
    recv: PhantomData<Recv>,
    ctx: PhantomData<Ctx>,
}

/// Helper for implementing [`DispatchTypes`] for
/// [`poll`](crate::threads::poll) threads that will use
/// [`DispatchSelector`] with large object messages.
///
/// This type contains no information, and provides an implementation
/// of [`DispatchTypes`].  Its purpose is to reduce the burden of
/// implementing [`DispatchTypes`] to providing type parameters that
/// satisfy the constraints.
///
/// # Type Parameters
///
/// - `InMsg`: Type of inbound messages.
///
/// - `OutMsg`: Type of outbound messages.
///
/// - `LargeObjWrapper`: Type of enveloped [`LargeObjProto`] messages consumed
///   by `LargeObjMsgAuth`.
///
/// - `LargeObjMsgAuth`: Type of message authenticator used for
///   [`LargeObjProto`] messages.  This is distinct from the application-layer
///   message authenticator.
///
/// - `Epochs`: ID generator for epochs.
///
/// - `Chans`: Type of [`Channels`] instance for managing low-level channels.
///
/// - `ChansConfig`: Type of configuration objects for creating `Chans`.
///
/// - `ChansCreateError`: Type of errors that can occur creating `Chans`.
///
/// - `Resolve`: The [`Addrs`] instance to use to for resolution.
///
/// - `Types`: [`LargeObjProtoTypes`] instance for the large object protocol.
///
/// - `Ctx`: A context type that implements [`Channels`].
#[derive(Debug)]
pub struct LargeObjDispatchTypes<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<LargeObjMsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<LargeObjMsg<Types::HashID>,
                    DispatchThreadCtx<Chans, Ctx>>
    + LargeObjOfferStream<Types::HashID,
                          DispatchThreadCtx<Chans, Ctx>>
    + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags: Send,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<LargeObjMsg<Types::HashID>, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<Types::HashID, DispatchThreadCtx<Chans, Ctx>>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::MsgAuthN: Clone + Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Prin: Eq + Hash,
    Types::IDs: Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::Recv: Send,
{
    wrapper: PhantomData<LargeObjWrapper>,
    msgauth: PhantomData<LargeObjMsgAuth>,
    resolve: PhantomData<Resolve>,
    epochs: PhantomData<Epochs>,
    outmsg: PhantomData<OutMsg>,
    inmsg: PhantomData<InMsg>,
    chans: PhantomData<Chans>,
    types: PhantomData<Types>,
    ctx: PhantomData<Ctx>,
}

/// Helper for implementing [`PollThreadTypes`] for
/// [`poll`](crate::threads::poll) threads that will use
/// [`StreamMulticaster`] with datagram messages.
///
/// This type contains no information, and provides an implementation
/// of [`PollThreadTypes`].  Its purpose is to reduce the burden of
/// implementing [`PollThreadTypes`] to providing type parameters that
/// satisfy the constraints.
///
/// # Type Parameters
///
/// - `InMsg`: Type of inbound messages.
///
/// - `OutMsg`: Type of outbound messages.
///
/// - `Wrapper`: Type of enveloped inbound messages consumed by `MsgAuth`.
///
/// - `MsgAuth`: Type of message authenticator.
///
/// - `Epochs`: ID generator for epochs.
///
/// - `Chans`: Type of [`Channels`] instance for managing low-level channels.
///
/// - `ChansConfig`: Type of configuration objects for creating `Chans`.
///
/// - `Resolve`: The [`Addrs`] instance to use to for resolution.
///
/// - `Msgs`: Type of [`PrivateMsgs`] instance for generating messages.
///
/// - `Recv`: Type of [`AuthNMsgRecv`] instance for receiving messages.
///
/// - `Ctx`: A context type that implements [`Channels`].
#[derive(Debug)]
pub struct DatagramMulticastPollTypes<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send,
    MsgAuth::Prin: Eq + Hash,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: SharedMsgs<MulticastStreamIdx, OutMsg> + Send {
    resolve: PhantomData<Resolve>,
    epochs: PhantomData<Epochs>,
    msgauth: PhantomData<MsgAuth>,
    wrapper: PhantomData<Wrapper>,
    outmsg: PhantomData<OutMsg>,
    inmsg: PhantomData<InMsg>,
    chans: PhantomData<Chans>,
    msgs: PhantomData<Msgs>,
    recv: PhantomData<Recv>,
    ctx: PhantomData<Ctx>
}

/// Helper for implementing [`PollThreadTypes`] for
/// [`poll`](crate::threads::poll) threads that will use
/// [`StreamMulticaster`] with large object messages.
///
/// This type contains no information, and provides an implementation
/// of [`PollThreadTypes`].  Its purpose is to reduce the burden of
/// implementing [`PollThreadTypes`] to providing type parameters that
/// satisfy the constraints.
///
/// # Type Parameters
///
/// - `InMsg`: Type of inbound messages.
///
/// - `OutMsg`: Type of outbound messages.
///
/// - `LargeObjWrapper`: Type of enveloped [`LargeObjProto`] messages consumed
///   by `LargeObjMsgAuth`.
///
/// - `LargeObjMsgAuth`: Type of message authenticator used for
///   [`LargeObjProto`] messages.  This is distinct from the application-layer
///   message authenticator.
///
/// - `Epochs`: ID generator for epochs.
///
/// - `Chans`: Type of [`Channels`] instance for managing low-level channels.
///
/// - `ChansConfig`: Type of configuration objects for creating `Chans`.
///
/// - `ChansCreateError`: Type of errors that can occur creating `Chans`.
///
/// - `Resolve`: The [`Addrs`] instance to use to for resolution.
///
/// - `Types`: [`LargeObjProtoTypes`] instance for the large object protocol.
///
/// - `Ctx`: A context type that implements [`Channels`].
#[derive(Debug)]
pub struct LargeObjMulticastPollTypes<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Config: Send,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash + Send,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg> + Send,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash {
    wrapper: PhantomData<LargeObjWrapper>,
    msgauth: PhantomData<LargeObjMsgAuth>,
    resolve: PhantomData<Resolve>,
    epochs: PhantomData<Epochs>,
    outmsg: PhantomData<OutMsg>,
    inmsg: PhantomData<InMsg>,
    chans: PhantomData<Chans>,
    types: PhantomData<Types>,
    ctx: PhantomData<Ctx>
}

impl<Epochs, H, Resolve, Ctx> Clone
    for DispatchLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Eq + Hash,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    #[inline]
    fn clone(&self) -> Self {
        DispatchLargeObjPushModeTypes {
            resolve: self.resolve,
            epochs: self.epochs,
            hash: self.hash,
            ctx: self.ctx
        }
    }
}

impl<Epochs, H, Resolve, Ctx> Clone
    for SelectorLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    #[inline]
    fn clone(&self) -> Self {
        SelectorLargeObjPushModeTypes {
            resolve: self.resolve,
            epochs: self.epochs,
            hash: self.hash,
            ctx: self.ctx
        }
    }
}

impl<Party, Epochs, H, Resolve, Ctx> Clone
    for MulticastLargeObjPushModeTypes<Party, Epochs, H, Resolve, Ctx>
where
    Party: Clone + Debug + Display + Eq + Hash,
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    #[inline]
    fn clone(&self) -> Self {
        MulticastLargeObjPushModeTypes {
            resolve: self.resolve,
            epochs: self.epochs,
            party: self.party,
            hash: self.hash,
            ctx: self.ctx
        }
    }
}

impl<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> Clone
    for DatagramSelectorPollTypes<
        InMsg,
        OutMsg,
        Wrapper,
        MsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Msgs,
        Recv,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send + Sync,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: PrivateMsgs<OutMsg> + Send
{
    #[inline]
    fn clone(&self) -> Self {
        DatagramSelectorPollTypes {
            msgauth: self.msgauth,
            wrapper: self.wrapper,
            resolve: self.resolve,
            outmsg: self.outmsg,
            epochs: self.epochs,
            inmsg: self.inmsg,
            chans: self.chans,
            msgs: self.msgs,
            recv: self.recv,
            ctx: self.ctx
        }
    }
}

impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Clone
    for LargeObjSelectorPollTypes<
        InMsg,
        OutMsg,
        LargeObjWrapper,
        LargeObjMsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Types,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::SessionPrin: Send + Sync,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash
{
    #[inline]
    fn clone(&self) -> Self {
        LargeObjSelectorPollTypes {
            wrapper: self.wrapper,
            msgauth: self.msgauth,
            resolve: self.resolve,
            epochs: self.epochs,
            outmsg: self.outmsg,
            inmsg: self.inmsg,
            chans: self.chans,
            types: self.types,
            ctx: self.ctx
        }
    }
}

impl<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans, ChansConfig,
     ChansCreateError, Resolve, Msgs, Recv, Ctx> Clone
    for DatagramDispatchTypes<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans,
                              ChansConfig, ChansCreateError, Resolve,
                              Msgs, Recv, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Default + Debug + Display + Eq,
    OutMsg: Clone,
    MsgAuth: Clone + Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    ChansCreateError: Debug + Display,
    ChansConfig: Send,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<MsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>
    + PullStream<Wrapper>
    + StreamReporter<
        MsgAuth::SessionPrin,
        StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>,
        Chans::Stream,
    >,
    Chans::Param: Clone + Debug + Display + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg>,
    Msgs: PrivateMsgs<OutMsg> + Send,
{
    #[inline]
    fn clone(&self) -> Self {
        DatagramDispatchTypes {
            msgauth: self.msgauth,
            wrapper: self.wrapper,
            resolve: self.resolve,
            outmsg: self.outmsg,
            epochs: self.epochs,
            inmsg: self.inmsg,
            chans: self.chans,
            msgs: self.msgs,
            recv: self.recv,
            ctx: self.ctx
        }
    }
}

impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Clone for LargeObjDispatchTypes<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<LargeObjMsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<LargeObjMsg<Types::HashID>,
                    DispatchThreadCtx<Chans, Ctx>>
    + LargeObjOfferStream<Types::HashID,
                          DispatchThreadCtx<Chans, Ctx>>
    + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags: Send,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<LargeObjMsg<Types::HashID>, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<Types::HashID, DispatchThreadCtx<Chans, Ctx>>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::MsgAuthN: Clone + Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Prin: Eq + Hash,
    Types::IDs: Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::Recv: Send,
{
    #[inline]
    fn clone(&self) -> Self {
        LargeObjDispatchTypes {
            msgauth: self.msgauth,
            wrapper: self.wrapper,
            resolve: self.resolve,
            epochs: self.epochs,
            outmsg: self.outmsg,
            inmsg: self.inmsg,
            chans: self.chans,
            types: self.types,
            ctx: self.ctx
        }
    }
}

impl<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> Clone
    for DatagramMulticastPollTypes<
        InMsg,
        OutMsg,
        Wrapper,
        MsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Msgs,
        Recv,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send,
    MsgAuth::Prin: Eq + Hash,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: SharedMsgs<MulticastStreamIdx, OutMsg> + Send
{
    #[inline]
    fn clone(&self) -> Self {
        DatagramMulticastPollTypes {
            msgauth: self.msgauth,
            wrapper: self.wrapper,
            resolve: self.resolve,
            outmsg: self.outmsg,
            epochs: self.epochs,
            inmsg: self.inmsg,
            chans: self.chans,
            msgs: self.msgs,
            recv: self.recv,
            ctx: self.ctx
        }
    }
}

impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Clone
    for LargeObjMulticastPollTypes<
        InMsg,
        OutMsg,
        LargeObjWrapper,
        LargeObjMsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Types,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Config: Send,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash + Send,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg> + Send,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash
{
    #[inline]
    fn clone(&self) -> Self {
        LargeObjMulticastPollTypes {
            msgauth: self.msgauth,
            wrapper: self.wrapper,
            resolve: self.resolve,
            epochs: self.epochs,
            outmsg: self.outmsg,
            inmsg: self.inmsg,
            chans: self.chans,
            types: self.types,
            ctx: self.ctx
        }
    }
}

impl<Epochs, H, Resolve, Ctx> Default
    for DispatchLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Eq + Hash,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    #[inline]
    fn default() -> Self {
        DispatchLargeObjPushModeTypes {
            resolve: PhantomData,
            epochs: PhantomData,
            hash: PhantomData,
            ctx: PhantomData
        }
    }
}

impl<Epochs, H, Resolve, Ctx> Default
    for SelectorLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    #[inline]
    fn default() -> Self {
        SelectorLargeObjPushModeTypes {
            resolve: PhantomData,
            epochs: PhantomData,
            hash: PhantomData,
            ctx: PhantomData
        }
    }
}

impl<Party, Epochs, H, Resolve, Ctx> Default
    for MulticastLargeObjPushModeTypes<Party, Epochs, H, Resolve, Ctx>
where
    Party: Clone + Debug + Display + Eq + Hash,
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    #[inline]
    fn default() -> Self {
        MulticastLargeObjPushModeTypes {
            resolve: PhantomData,
            epochs: PhantomData,
            party: PhantomData,
            hash: PhantomData,
            ctx: PhantomData
        }
    }
}

impl<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> Default
    for DatagramSelectorPollTypes<
        InMsg,
        OutMsg,
        Wrapper,
        MsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Msgs,
        Recv,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send + Sync,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: PrivateMsgs<OutMsg> + Send
{
    #[inline]
    fn default() -> Self {
        DatagramSelectorPollTypes {
            msgauth: PhantomData,
            wrapper: PhantomData,
            resolve: PhantomData,
            outmsg: PhantomData,
            epochs: PhantomData,
            inmsg: PhantomData,
            chans: PhantomData,
            msgs: PhantomData,
            recv: PhantomData,
            ctx: PhantomData
        }
    }
}

impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Default
    for LargeObjSelectorPollTypes<
        InMsg,
        OutMsg,
        LargeObjWrapper,
        LargeObjMsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Types,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::SessionPrin: Send + Sync,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash
{
    #[inline]
    fn default() -> Self {
        LargeObjSelectorPollTypes {
            wrapper: PhantomData,
            msgauth: PhantomData,
            resolve: PhantomData,
            epochs: PhantomData,
            outmsg: PhantomData,
            inmsg: PhantomData,
            chans: PhantomData,
            types: PhantomData,
            ctx: PhantomData
        }
    }
}

impl<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans, ChansConfig,
     ChansCreateError, Resolve, Msgs, Recv, Ctx> Default
    for DatagramDispatchTypes<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans,
                              ChansConfig, ChansCreateError, Resolve,
                              Msgs, Recv, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Default + Debug + Display + Eq,
    OutMsg: Clone,
    MsgAuth: Clone + Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    ChansCreateError: Debug + Display,
    ChansConfig: Send,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<MsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>
    + PullStream<Wrapper>,
    Chans::Param: Clone + Debug + Display + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg>,
    Msgs: PrivateMsgs<OutMsg> + Send,
{
    #[inline]
    fn default() -> Self {
        DatagramDispatchTypes {
            msgauth: PhantomData,
            wrapper: PhantomData,
            resolve: PhantomData,
            outmsg: PhantomData,
            epochs: PhantomData,
            inmsg: PhantomData,
            chans: PhantomData,
            msgs: PhantomData,
            recv: PhantomData,
            ctx: PhantomData
        }
    }
}

impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Default for LargeObjDispatchTypes<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<LargeObjMsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<LargeObjMsg<Types::HashID>,
                    DispatchThreadCtx<Chans, Ctx>>
    + LargeObjOfferStream<Types::HashID,
                          DispatchThreadCtx<Chans, Ctx>>
    + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags: Send,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<LargeObjMsg<Types::HashID>, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<Types::HashID, DispatchThreadCtx<Chans, Ctx>>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::MsgAuthN: Clone + Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Prin: Eq + Hash,
    Types::IDs: Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::Recv: Send,
{
    #[inline]
    fn default() -> Self {
        LargeObjDispatchTypes {
            msgauth: PhantomData,
            wrapper: PhantomData,
            resolve: PhantomData,
            epochs: PhantomData,
            outmsg: PhantomData,
            inmsg: PhantomData,
            chans: PhantomData,
            types: PhantomData,
            ctx: PhantomData,
        }
    }
}

impl<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> Default
    for DatagramMulticastPollTypes<
        InMsg,
        OutMsg,
        Wrapper,
        MsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Msgs,
        Recv,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send,
    MsgAuth::Prin: Eq + Hash,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: SharedMsgs<MulticastStreamIdx, OutMsg> + Send
{
    #[inline]
    fn default() -> Self {
        DatagramMulticastPollTypes {
            msgauth: PhantomData,
            wrapper: PhantomData,
            resolve: PhantomData,
            outmsg: PhantomData,
            epochs: PhantomData,
            inmsg: PhantomData,
            chans: PhantomData,
            msgs: PhantomData,
            recv: PhantomData,
            ctx: PhantomData
        }
    }
}

impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Default
    for LargeObjMulticastPollTypes<
        InMsg,
        OutMsg,
        LargeObjWrapper,
        LargeObjMsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Types,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Config: Send,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash + Send,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg> + Send,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash
{
    #[inline]
    fn default() -> Self {
        LargeObjMulticastPollTypes {
            msgauth: PhantomData,
            wrapper: PhantomData,
            resolve: PhantomData,
            epochs: PhantomData,
            outmsg: PhantomData,
            inmsg: PhantomData,
            chans: PhantomData,
            types: PhantomData,
            ctx: PhantomData
        }
    }
}

unsafe impl<Epochs, H, Resolve, Ctx> Send
    for DispatchLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Eq + Hash,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
}

unsafe impl<Epochs, H, Resolve, Ctx> Send
    for SelectorLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
}

unsafe impl<Party, Epochs, H, Resolve, Ctx> Send
    for MulticastLargeObjPushModeTypes<Party, Epochs, H, Resolve, Ctx>
where
    Party: Clone + Debug + Display + Eq + Hash,
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
}

unsafe impl<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> Send
    for DatagramSelectorPollTypes<
        InMsg,
        OutMsg,
        Wrapper,
        MsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Msgs,
        Recv,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send + Sync,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: PrivateMsgs<OutMsg> + Send
{
}

unsafe impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Send
    for LargeObjSelectorPollTypes<
        InMsg,
        OutMsg,
        LargeObjWrapper,
        LargeObjMsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Types,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::SessionPrin: Send + Sync,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash
{
}

unsafe impl<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans, ChansConfig,
     ChansCreateError, Resolve, Msgs, Recv, Ctx> Send
    for DatagramDispatchTypes<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans,
                              ChansConfig, ChansCreateError, Resolve,
                              Msgs, Recv, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Default + Debug + Display + Eq,
    OutMsg: Clone,
    MsgAuth: Clone + Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    ChansCreateError: Debug + Display,
    ChansConfig: Send,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<MsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>
    + PullStream<Wrapper>,
    Chans::Param: Clone + Debug + Display + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    Recv: AuthNMsgRecv< MsgAuth::Prin, MsgAuth::AuthNMsg>,
    Msgs: PrivateMsgs<OutMsg> + Send,
{
}

unsafe impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Send for LargeObjDispatchTypes<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<LargeObjMsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<LargeObjMsg<Types::HashID>,
                    DispatchThreadCtx<Chans, Ctx>>
    + LargeObjOfferStream<Types::HashID,
                          DispatchThreadCtx<Chans, Ctx>>
    + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags: Send,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<LargeObjMsg<Types::HashID>, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<Types::HashID, DispatchThreadCtx<Chans, Ctx>>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::MsgAuthN: Clone + Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Prin: Eq + Hash,
    Types::IDs: Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::Recv: Send,
{
}

unsafe impl<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> Send
    for DatagramMulticastPollTypes<
        InMsg,
        OutMsg,
        Wrapper,
        MsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Msgs,
        Recv,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send,
    MsgAuth::Prin: Eq + Hash,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: SharedMsgs<MulticastStreamIdx, OutMsg> + Send
{
}

unsafe impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Send
    for LargeObjMulticastPollTypes<
        InMsg,
        OutMsg,
        LargeObjWrapper,
        LargeObjMsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Types,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Config: Send,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash + Send,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg> + Send,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash
{
}

unsafe impl<Epochs, H, Resolve, Ctx> Sync
    for DispatchLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Eq + Hash,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
}

unsafe impl<Epochs, H, Resolve, Ctx> Sync
    for SelectorLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
}

unsafe impl<Party, Epochs, H, Resolve, Ctx> Sync
    for MulticastLargeObjPushModeTypes<Party, Epochs, H, Resolve, Ctx>
where
    Party: Clone + Debug + Display + Eq + Hash,
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
}

unsafe impl<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> Sync
    for DatagramSelectorPollTypes<
        InMsg,
        OutMsg,
        Wrapper,
        MsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Msgs,
        Recv,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send + Sync,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: PrivateMsgs<OutMsg> + Send
{
}

unsafe impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Sync
    for LargeObjSelectorPollTypes<
        InMsg,
        OutMsg,
        LargeObjWrapper,
        LargeObjMsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Types,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::SessionPrin: Send + Sync,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash
{
}

unsafe impl<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans, ChansConfig,
     ChansCreateError, Resolve, Msgs, Recv, Ctx> Sync
    for DatagramDispatchTypes<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans,
                              ChansConfig, ChansCreateError, Resolve,
                              Msgs, Recv, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Default + Debug + Display + Eq,
    OutMsg: Clone,
    MsgAuth: Clone + Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    ChansCreateError: Debug + Display,
    ChansConfig: Send,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<MsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>
    + PullStream<Wrapper>,
    Chans::Param: Clone + Debug + Display + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg >,
    Msgs: PrivateMsgs<OutMsg> + Send,
{
}

unsafe impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Sync for LargeObjDispatchTypes<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<LargeObjMsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<LargeObjMsg<Types::HashID>,
                    DispatchThreadCtx<Chans, Ctx>>
    + LargeObjOfferStream<Types::HashID,
                          DispatchThreadCtx<Chans, Ctx>>
    + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags: Send,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<LargeObjMsg<Types::HashID>, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<Types::HashID, DispatchThreadCtx<Chans, Ctx>>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::MsgAuthN: Clone + Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Prin: Eq + Hash,
    Types::IDs: Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::Recv: Send,
{
}

unsafe impl<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> Sync
    for DatagramMulticastPollTypes<
        InMsg,
        OutMsg,
        Wrapper,
        MsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Msgs,
        Recv,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send,
    MsgAuth::Prin: Eq + Hash,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: SharedMsgs<MulticastStreamIdx, OutMsg> + Send
{
}

unsafe impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> Sync
    for LargeObjMulticastPollTypes<
        InMsg,
        OutMsg,
        LargeObjWrapper,
        LargeObjMsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Types,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Config: Send,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash + Send,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg> + Send,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash
{
}

impl<Epochs, H, Resolve, Ctx> PrivateLargeObjPushModeTypes<Ctx>
    for DispatchLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Eq + Hash,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    type Frags = <Ctx::Stream as LargeObjStream<Ctx>>::Frags;
    type BatchID = StreamSelectorBatch<
        Epochs::Item,
        <Ctx::Stream as PushStream<Ctx>>::BatchID
    >;
    type HashID = H::HashID;
    type Hash = H;
    type AddErrorCompletable = <
        <Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
            as RecoverableError
    >::Completable;
    type AddError = SelectorBatchError<
        Epochs::Item,
        <Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
    >;
    type CancelBatchErrorCompletable = <
        <Ctx::Stream as PushStream<Ctx>>::CancelBatchError as RecoverableError
    >::Completable;
    type CancelBatchError = SelectorBatchError<
        Epochs::Item,
        <Ctx::Stream as PushStream<Ctx>>::CancelBatchError
    >;
    type FinishBatchErrorCompletable = <
        <Ctx::Stream as PushStream<Ctx>>::FinishBatchError as RecoverableError
    >::Completable;
    type FinishBatchError = SelectorBatchError<
        Epochs::Item,
        <Ctx::Stream as PushStream<Ctx>>::FinishBatchError
    >;
    type StartBatchErrorCompletable = SelectorBatchSelectError<
        Infallible,
        (),
        <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
         as RecoverableError>::Completable,
        Epochs::Item
    >;
    type StartBatchError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            DispatchSelectorSelectError<
                StreamID<Ctx::Addr, Ctx::ChannelID, Ctx::Param>
            >,
            (),
            <Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError,
            Epochs::Item
        >
    >;
    type PushFragErrorCompletable = SelectorBatchSelectError<
        Infallible,
        (),
        <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
         as RecoverableError>::Completable,
        Epochs::Item
    >;
    type PushFragError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            DispatchSelectorSelectError<
                StreamID<Ctx::Addr, Ctx::ChannelID, Ctx::Param>
            >,
            (),
            <Ctx::Stream as LargeObjStream<Ctx>>::PushFragError,
            Epochs::Item
        >
    >;
    type PushOfferErrorCompletable = SelectorBatchSelectError<
        Infallible,
        (),
        <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
         as RecoverableError>::Completable,
        Epochs::Item
    >;
    type PushOfferError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            DispatchSelectorSelectError<
                StreamID<Ctx::Addr, Ctx::ChannelID, Ctx::Param>
            >,
            (),
            <Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError,
            Epochs::Item
        >
    >;
    type StreamFlags = <Ctx::Stream as PushStream<Ctx>>::StreamFlags;
    type Stream = DispatchSelector<
        Epochs,
        StreamID<Ctx::Addr, Ctx::ChannelID, Ctx::Param>,
        Ctx::Stream,
        Ctx
    >;
    type PullStreams = NullPullStreams<()>;
}

impl<Epochs, H, Resolve, Ctx> PrivateLargeObjPushModeTypes<Ctx>
    for SelectorLargeObjPushModeTypes<Epochs, H, Resolve, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    type Frags = <Ctx::Stream as LargeObjStream<Ctx>>::Frags;
    type BatchID = StreamSelectorBatch<
        Epochs::Item,
        <Ctx::Stream as PushStream<Ctx>>::BatchID
    >;
    type HashID = H::HashID;
    type Hash = H;
    type AddErrorCompletable = <
        <Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
            as RecoverableError
    >::Completable;
    type AddError = SelectorBatchError<
        Epochs::Item,
        <Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
    >;
    type CancelBatchErrorCompletable = <
        <Ctx::Stream as PushStream<Ctx>>::CancelBatchError as RecoverableError
    >::Completable;
    type CancelBatchError = SelectorBatchError<
        Epochs::Item,
        <Ctx::Stream as PushStream<Ctx>>::CancelBatchError
    >;
    type FinishBatchErrorCompletable = <
        <Ctx::Stream as PushStream<Ctx>>::FinishBatchError as RecoverableError
    >::Completable;
    type FinishBatchError = SelectorBatchError<
        Epochs::Item,
        <Ctx::Stream as PushStream<Ctx>>::FinishBatchError
    >;
    type StartBatchErrorCompletable = SelectorBatchSelectError<
        Infallible,
        (),
        <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
         as RecoverableError>::Completable,
        Epochs::Item
    >;
    type StartBatchError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            StreamSelectorSelectRefreshError<
                Resolve::AddrsError,
                Ctx::ParamsError,
                StreamID<Ctx::Addr, ConnChannelID<Ctx::ChannelID>, Ctx::Param>
            >,
            (),
            <Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError,
            Epochs::Item
        >
    >;
    type PushFragErrorCompletable = SelectorBatchSelectError<
        Infallible,
        (),
        <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
         as RecoverableError>::Completable,
        Epochs::Item
    >;
    type PushFragError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            StreamSelectorSelectRefreshError<
                Resolve::AddrsError,
                Ctx::ParamsError,
                StreamID<Ctx::Addr, ConnChannelID<Ctx::ChannelID>, Ctx::Param>
            >,
            (),
            <Ctx::Stream as LargeObjStream<Ctx>>::PushFragError,
            Epochs::Item
        >
    >;
    type PushOfferErrorCompletable = SelectorBatchSelectError<
        Infallible,
        (),
        <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
         as RecoverableError>::Completable,
        Epochs::Item
    >;
    type PushOfferError = SelectorBatchError<
        Epochs::Item,
        SelectorBatchSelectError<
            StreamSelectorSelectRefreshError<
                Resolve::AddrsError,
                Ctx::ParamsError,
                StreamID<Ctx::Addr, ConnChannelID<Ctx::ChannelID>, Ctx::Param>
            >,
            (),
            <Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError,
            Epochs::Item
        >
    >;
    type StreamFlags = <Ctx::Stream as PushStream<Ctx>>::StreamFlags;
    type Stream = StreamSelector<Epochs, Resolve, Ctx>;
    type PullStreams = SelectedPullStreams<
        StreamID<Ctx::Addr, Ctx::ChannelID, Ctx::Param>,
        Ctx::Stream
    >;
}

impl<Party, Epochs, H, Resolve, Ctx> SharedLargeObjPushModeTypes<Ctx>
    for MulticastLargeObjPushModeTypes<Party, Epochs, H, Resolve, Ctx>
where
    Party: Clone + Debug + Display + Eq + Hash,
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    H: Clone + HashAlgo,
    H::HashID: Clone + Debug + Display + Hash + HashID + Eq,
    Ctx: Channels<()>,
    Ctx::OutNegoParam: Clone + Default + for<'a> Deserialize<'a>
        + Eq + Hash + Serialize + Send,
    Ctx::Stream: Clone + LargeObjStream<Ctx>
        + LargeObjOfferStream<H::HashID, Ctx>
        + LargeObjStream<Ctx>
        + PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>
        + PushStreamPrivate<Ctx>
        + PushStream<Ctx>,
    <Ctx::Stream as PushStream<Ctx>>::BatchID: Display,
    <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
     as RecoverableError>::Permanent: ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Ctx::Addr>,
    Resolve::Origin: Clone + Display + Eq + Hash
{
    type Parties = Vec<MulticastStreamIdx>;
    type Frags = StreamMulticasterFrags<<Ctx::Stream as LargeObjStream<Ctx>>::Frags>;
    type BatchID = CompoundBatchID;
    type PartyID = MulticastStreamIdx;
    type HashID = H::HashID;
    type Hash = H;
    type AddErrorCompletable = ErrorSet<
        MulticastStreamIdx,
        RetryResult<
            (),
            <Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddRetry
        >,
        <<Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
         as RecoverableError>::Completable
    >;
    type AddError = CompoundBatchError<
        MulticastStreamIdx,
        RetryResult<
            (),
            <Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddRetry
        >,
        SelectorBatchError<
            Epochs::Item,
            <Ctx::Stream as PushStreamAdd<LargeObjMsg<H::HashID>, Ctx>>::AddError
        >
    >;
    type CancelBatchErrorCompletable = ErrorSet<
        MulticastStreamIdx,
        RetryResult<
            (),
            <Ctx::Stream as PushStream<Ctx>>::CancelBatchRetry
        >,
        <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
         as RecoverableError>::Completable
    >;
    type CancelBatchError = CompoundBatchError<
        MulticastStreamIdx,
        RetryResult<
            (),
            <Ctx::Stream as PushStream<Ctx>>::CancelBatchRetry
        >,
        SelectorBatchError<
            Epochs::Item,
            <Ctx::Stream as PushStream<Ctx>>::CancelBatchError
        >
    >;
    type FinishBatchErrorCompletable = ErrorSet<
        MulticastStreamIdx,
        RetryResult<
            (),
            StreamFinishCancel<
                <Ctx::Stream as PushStream<Ctx>>::FinishBatchRetry,
                <Ctx::Stream as PushStream<Ctx>>::CancelBatchRetry
            >
        >,
        StreamFinishCancel<
            <<Ctx::Stream as PushStream<Ctx>>::FinishBatchError
             as RecoverableError>::Completable,
            <<Ctx::Stream as PushStream<Ctx>>::CancelBatchError
             as RecoverableError>::Completable,
        >
    >;
    type FinishBatchError = CompoundBatchError<
        MulticastStreamIdx,
        RetryResult<
            (),
            StreamFinishCancel<
                <Ctx::Stream as PushStream<Ctx>>::FinishBatchRetry,
                <Ctx::Stream as PushStream<Ctx>>::CancelBatchRetry
            >
        >,
        StreamFinishCancel<
            SelectorBatchError<
                Epochs::Item,
                <Ctx::Stream as PushStream<Ctx>>::FinishBatchError
            >,
            SelectorBatchError<
                Epochs::Item,
                <Ctx::Stream as PushStream<Ctx>>::CancelBatchError
            >
        >
    >;
    type StartBatchErrorCompletable = StreamMulticasterStartError<
        ErrorSet<
            MulticastStreamIdx,
            RetryIndefResult<
                (),
                SelectorBatchSelectError<
                    Instant,
                    (),
                    <Ctx::Stream as PushStreamPrivate<Ctx>>::SelectRetry,
                    Epochs::Item
                >
            >,
            SelectorBatchSelectError<
                Infallible,
                (),
                <<Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError
                 as RecoverableError>::Completable,
                Epochs::Item
            >
        >,
        ErrorSet<
            MulticastStreamIdx,
            RetryResult<
                StreamSelectorBatch<
                    Epochs::Item,
                    <Ctx::Stream as PushStream<Ctx>>::BatchID
                >,
                <Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchRetry
            >,
            <<Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
             as RecoverableError>::Completable
        >,
        StreamMulticasterSelections<
            SelectorSelections<
                DenseItemID<Epochs::Item>,
                <Ctx::Stream as PushStreamPrivate<Ctx>>::Selections
            >
        >,
        <Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchStreamBatches,
    >;
    type StartBatchError = StreamMulticasterStartError<
        SelectionsError<
            ErrorSet<
                MulticastStreamIdx,
                RetryIndefResult<
                    (),
                    SelectorBatchSelectError<
                        Instant,
                        (),
                        <Ctx::Stream as PushStreamPrivate<Ctx>>::SelectRetry,
                        Epochs::Item
                    >
                >,
                SelectorBatchError<
                    Epochs::Item,
                    SelectorBatchSelectError<
                        StreamSelectorSelectRefreshError<
                            Resolve::AddrsError,
                            Ctx::ParamsError,
                            StreamID<Ctx::Addr, ConnChannelID<Ctx::ChannelID>,
                                     Ctx::Param>
                        >,
                        (),
                        <Ctx::Stream as PushStreamPrivate<Ctx>>::SelectError,
                        Epochs::Item
                    >
                >
            >,
            usize
        >,
        SelectionsError<
            ErrorSet<
                MulticastStreamIdx,
                RetryResult<
                    StreamSelectorBatch<
                        Epochs::Item,
                        <Ctx::Stream as PushStream<Ctx>>::BatchID
                    >,
                    <Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchRetry
                >,
                SelectionsError<
                    SelectorBatchError<
                        Epochs::Item,
                        <Ctx::Stream as PushStreamPrivate<Ctx>>::CreateBatchError
                    >,
                    ()
                >
            >,
            usize
        >,
        StreamMulticasterSelections<
            SelectorSelections<
                DenseItemID<Epochs::Item>,
                <Ctx::Stream as PushStreamPrivate<Ctx>>::Selections
            >
        >,
        <Ctx::Stream as PushStreamPrivate<Ctx>>::StartBatchStreamBatches,
    >;
    type PushFragErrorCompletable = ErrorSet<
        MulticastStreamIdx,
        RetryIndefResult<
            Option<Instant>,
            SelectorBatchSelectError<
                Instant,
                (),
                <Ctx::Stream as LargeObjStream<Ctx>>::PushFragRetry,
                Epochs::Item
            >
        >,
        SelectorBatchSelectError<
            Infallible,
            (),
            <<Ctx::Stream as LargeObjStream<Ctx>>::PushFragError
             as RecoverableError>::Completable,
            Epochs::Item
        >
    >;
    type PushFragError = ErrorSet<
        MulticastStreamIdx,
        RetryIndefResult<
            Option<Instant>,
            SelectorBatchSelectError<
                Instant,
                (),
                <Ctx::Stream as LargeObjStream<Ctx>>::PushFragRetry,
                Epochs::Item
            >
        >,
        SelectorBatchError<
            Epochs::Item,
            SelectorBatchSelectError<
                StreamSelectorSelectRefreshError<
                    Resolve::AddrsError,
                    Ctx::ParamsError,
                    StreamID<Ctx::Addr, ConnChannelID<Ctx::ChannelID>,
                             Ctx::Param>
                >,
                (),
                <Ctx::Stream as LargeObjStream<Ctx>>::PushFragError,
                Epochs::Item
            >
        >
    >;
    type PushOfferErrorCompletable = ErrorSet<
        MulticastStreamIdx,
        RetryIndefResult<
            Option<Instant>,
            SelectorBatchSelectError<
                Instant,
                (),
                <Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferRetry,
                Epochs::Item
            >
        >,
        SelectorBatchSelectError<
            Infallible,
            (),
            <<Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError
             as RecoverableError>::Completable,
            Epochs::Item
        >
    >;
    type PushOfferError = ErrorSet<
        MulticastStreamIdx,
        RetryIndefResult<
            Option<Instant>,
            SelectorBatchSelectError<
                Instant,
                (),
                <Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferRetry,
                Epochs::Item
            >
        >,
        SelectorBatchError<
            Epochs::Item,
            SelectorBatchSelectError<
                StreamSelectorSelectRefreshError<
                    Resolve::AddrsError,
                    Ctx::ParamsError,
                    StreamID<Ctx::Addr, ConnChannelID<Ctx::ChannelID>, Ctx::Param>
                >,
                (),
                <Ctx::Stream as LargeObjOfferStream<H::HashID, Ctx>>::PushOfferError,
                Epochs::Item
            >
        >
    >;
    type IndefParties = Vec<MulticastStreamIdx>;
    type PartiesError = Infallible;
    type StreamFlags = <Ctx::Stream as PushStream<Ctx>>::StreamFlags;
    type Stream = StreamMulticaster<
        Party,
        StreamSelector<Epochs, Resolve, Ctx>,
        Ctx
    >;
    type PullStreams = StreamMulticastPullStreams<
        SelectedPullStreams<
            StreamID<Ctx::Addr, Ctx::ChannelID, Ctx::Param>,
            Ctx::Stream
        >
    >;
}

impl<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> PollThreadTypes<Ctx>
    for DatagramSelectorPollTypes<
        InMsg,
        OutMsg,
        Wrapper,
        MsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Msgs,
        Recv,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send + Sync,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: PrivateMsgs<OutMsg> + Send
{
    type Addr = Chans::Addr;
    type AuthNChan = Chans::Stream;
    type AuthNMsg = MsgAuth::AuthNMsg;
    type ChanShutdownError = Chans::StreamShutdownError;
    type ChanShutdownRetry = Chans::StreamShutdownRetry;
    type ChannelID = Chans::ChannelID;
    type ChannelParam = Chans::Param;
    type Chans = Chans;
    type ChansConfig = ChansConfig;
    type ChansCreateError = ChansCreateError;
    type InMsg = InMsg;
    type Mode = PrivateDatagramPushMode<
        OutMsg,
        StreamSelector<
            Epochs,
            Resolve,
            PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
        >,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >;
    type ModeConfig = PrivateDatagramModeConfig;
    type ModeCreateError = Infallible;
    type MsgAuth = MsgAuth;
    type MsgAuthConfig = MsgAuth::Config;
    type MsgAuthCreateError = MsgAuth::CreateError;
    type MsgAuthError = MsgAuth::Error;
    type MsgPrin = MsgAuth::Prin;
    type Msgs = Msgs;
    type PullError = <Chans::Stream as PullStream<Wrapper>>::PullError;
    type PullStreams = SelectedPullStreams<
        StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>,
        Chans::Stream
    >;
    type Recv = Recv;
    type RecvError = Recv::RecvError;
    type RefreshCompletableError = Infallible;
    type RefreshError =
        ThreadedStreamSelectorError<Resolve::AddrsError, Chans::ParamsError>;
    type RefreshPermanentError =
        ThreadedStreamSelectorError<Resolve::AddrsError, Chans::ParamsError>;
    type RefreshRetry = Instant;
    type SessionPrin = MsgAuth::SessionPrin;
    type Stream = StreamSelector<
        Epochs,
        Resolve,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >;
    type StreamConfig = PartyConfig<
        Resolve::Config,
        Epochs::Config,
        String,
        Chans::OutNegoParam,
        Resolve::OriginConfig
    >;
    type StreamCreateError =
        StreamSelectorCreateError<Resolve::CreateError, Epochs::CreateError>;
    type Wrapper = Wrapper;
}

impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> PollThreadTypes<Ctx>
    for LargeObjSelectorPollTypes<
        InMsg,
        OutMsg,
        LargeObjWrapper,
        LargeObjMsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Types,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::SessionPrin: Send + Sync,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash
{
    type Addr = Chans::Addr;
    type AuthNChan = Chans::Stream;
    type AuthNMsg = LargeObjMsgAuth::AuthNMsg;
    type ChanShutdownError = Chans::StreamShutdownError;
    type ChanShutdownRetry = Chans::StreamShutdownRetry;
    type ChannelID = Chans::ChannelID;
    type ChannelParam = Chans::Param;
    type Chans = Chans;
    type ChansConfig = ChansConfig;
    type ChansCreateError = ChansCreateError;
    type InMsg = LargeObjMsg<Types::HashID>;
    type Mode = PrivateLargeObjPushMode<
        SelectorLargeObjPushModeTypes<
            Epochs,
            Types::Hash,
            Resolve,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        >,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >;
    type ModeConfig = PrivateLargeObjModeConfig;
    type ModeCreateError = Infallible;
    type MsgAuth = LargeObjMsgAuth;
    type MsgAuthConfig = <LargeObjMsgAuth as Create>::Config;
    type MsgAuthCreateError = <LargeObjMsgAuth as Create>::CreateError;
    type MsgAuthError = LargeObjMsgAuth::Error;
    type MsgPrin = Types::SessionPrin;
    type Msgs = Arc<
        Mutex<
            LargeObjProto<
                InMsg,
                OutMsg,
                (),
                <Chans::Stream as LargeObjStream<
                    PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
                >>::Frags,
                Types
            >
        >
    >;
    type PullError = <Chans::Stream as PullStream<LargeObjWrapper>>::PullError;
    type PullStreams = SelectedPullStreams<
        StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>,
        Chans::Stream
    >;
    type Recv = Arc<
        Mutex<
            LargeObjProto<
                InMsg,
                OutMsg,
                (),
                <Chans::Stream as LargeObjStream<
                    PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
                >>::Frags,
                Types
            >
        >
    >;
    type RecvError = WithMutexPoison<LargeObjRecvError<
        Types::HashID,
        <Types::AuthNTypes as MsgAuthNTypes<InMsg>>::AuthNError,
        <Types::AuthNTypes as MsgAuthNTypes<InMsg>>::DecodeError,
        <Types::Recv as AuthNMsgRecv<Types::Prin, Types::AuthNMsg>>::RecvError,
        <<Chans::Stream as LargeObjStream<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        >>::Frags as Frags>::RecvReqError,
    >>;
    type RefreshCompletableError = Infallible;
    type RefreshError =
        ThreadedStreamSelectorError<Resolve::AddrsError, Chans::ParamsError>;
    type RefreshPermanentError =
        ThreadedStreamSelectorError<Resolve::AddrsError, Chans::ParamsError>;
    type RefreshRetry = Instant;
    type SessionPrin = LargeObjMsgAuth::SessionPrin;
    type Stream = StreamSelector<
        Epochs,
        Resolve,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >;
    type StreamConfig = PartyConfig<
        Resolve::Config,
        Epochs::Config,
        String,
        Chans::OutNegoParam,
        Resolve::OriginConfig
    >;
    type StreamCreateError =
        StreamSelectorCreateError<Resolve::CreateError, Epochs::CreateError>;
    type Wrapper = LargeObjWrapper;
}

impl<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans, ChansConfig,
     ChansCreateError, Resolve, Msgs, Recv, Ctx> DispatchInboundTypes
    for DatagramDispatchTypes<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans,
                              ChansConfig, ChansCreateError, Resolve,
                              Msgs, Recv, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Default + Debug + Display + Eq,
    OutMsg: Clone,
    MsgAuth: Clone + Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    ChansCreateError: Debug + Display,
    ChansConfig: Send,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<MsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>
    + PullStream<Wrapper>,
    Chans::Param: Clone + Debug + Display + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg>,
    Msgs: PrivateMsgs<OutMsg> + Send,
{
    type InMsg = InMsg;
    type Wrapper = Wrapper;
    type OutMsg = OutMsg;
    type SessionPrin = MsgAuth::SessionPrin;
    type MsgPrin = MsgAuth::Prin;
    type AuthNMsg = MsgAuth::AuthNMsg;
    type MsgAuthError = MsgAuth::Error;
    type MsgAuth = MsgAuth;
}

impl<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans, ChansConfig,
     ChansCreateError, Resolve, Msgs, Recv, Ctx> DispatchTypes<Ctx>
    for DatagramDispatchTypes<InMsg, OutMsg, Wrapper, MsgAuth, Epochs, Chans,
                              ChansConfig, ChansCreateError, Resolve,
                              Msgs, Recv, Ctx>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Default + Debug + Display + Eq,
    OutMsg: Clone,
    MsgAuth: Clone + Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Prin: Eq + Hash,
    ChansCreateError: Debug + Display,
    ChansConfig: Send,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<MsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>
    + PullStream<Wrapper>,
    Chans::Param: Clone + Debug + Display + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<OutMsg, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg>,
    Msgs: PrivateMsgs<OutMsg> + Send,
{
    type Addr = Chans::Addr;
    type ChannelParam = Chans::Param;
    type ChannelID = Chans::ChannelID;
    type PullError = <Chans::Stream as PullStream<Wrapper>>::PullError;
    type RefreshRetry = Instant;
    type RefreshCompletableError = Infallible;
    type RefreshPermanentError = Infallible;
    type RefreshError = Infallible;
    type ReportStreamError = WithMutexPoison<DispatchSelectorRefreshError<
        StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>
    >>;
    type Stream = DispatchSelector<
        Epochs,
        StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>,
        Chans::Stream,
        DispatchThreadCtx<Chans, Ctx>
    >;
    type Msgs = Msgs;
    type Recv = Recv;
    type RecvError = Recv::RecvError;
    type AuthNChan = Chans::Stream;
    type ChansConfig = ChansConfig;
    type ChansCreateError = ChansCreateError;
    type ChanShutdownRetry = Chans::StreamShutdownRetry;
    type ChanShutdownError = Chans::StreamShutdownError;
    type Chans = Chans;
    type ModeConfig = PrivateDatagramModeConfig;
    type ModeCreateError = Infallible;
    type Mode = PrivateDatagramPushMode<
        OutMsg,
        DispatchSelector<
            Epochs,
            StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>,
            Chans::Stream,
            DispatchThreadCtx<Chans, Ctx>
        >,
        DispatchThreadCtx<Chans, Ctx>
    >;
}

impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> DispatchInboundTypes for LargeObjDispatchTypes<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<LargeObjMsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<LargeObjMsg<Types::HashID>,
                    DispatchThreadCtx<Chans, Ctx>>
    + LargeObjOfferStream<Types::HashID,
                          DispatchThreadCtx<Chans, Ctx>>
    + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags: Send,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<LargeObjMsg<Types::HashID>, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<Types::HashID, DispatchThreadCtx<Chans, Ctx>>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::MsgAuthN: Clone + Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Prin: Eq + Hash,
    Types::IDs: Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::Recv: Send,
{
    type InMsg = LargeObjMsg<Types::HashID>;
    type OutMsg = OutMsg;
    type Wrapper = LargeObjWrapper;
    type SessionPrin = LargeObjMsgAuth::SessionPrin;
    type MsgPrin = Types::SessionPrin;
    type AuthNMsg = LargeObjMsgAuth::AuthNMsg;
    type MsgAuth = LargeObjMsgAuth;
    type MsgAuthError = LargeObjMsgAuth::Error;
}

impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> DispatchTypes<Ctx> for LargeObjDispatchTypes<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
>
where
    Epochs: Create + Iterator,
    Epochs::Config: Default,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<&'a mut ThreadInnerCtx<Ctx>,
                                   Config = ChansConfig,
                                   CreateError = ChansCreateError>
        + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone + AuthNed<LargeObjMsgAuth::SessionPrin>
    + PushStream<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>
    + PushStreamAdd<LargeObjMsg<Types::HashID>,
                    DispatchThreadCtx<Chans, Ctx>>
    + LargeObjOfferStream<Types::HashID,
                          DispatchThreadCtx<Chans, Ctx>>
    + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone + Eq + Hash,
    <Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags: Send,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags as Frags>::Param: Send + Sync,
    <Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::BatchID: Display,
    <<Chans::Stream as PushStreamPrivate<DispatchThreadCtx<Chans, Ctx>>>::StartBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<LargeObjMsg<Types::HashID>, DispatchThreadCtx<Chans, Ctx>>>::AddError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::FinishBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<DispatchThreadCtx<Chans, Ctx>>>::CancelBatchError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::PushFragError
     as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<Types::HashID, DispatchThreadCtx<Chans, Ctx>>>::PushOfferError
     as RecoverableError>::Completable: ScopedError,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<DispatchThreadCtx<Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg>,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::MsgAuthN: Clone + Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Prin: Eq + Hash,
    Types::IDs: Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::Recv: Send,
{
    type Addr = Chans::Addr;
    type ChannelParam = Chans::Param;
    type ChannelID = Chans::ChannelID;
    type AuthNChan = Chans::Stream;
    type RefreshRetry = Instant;
    type RefreshCompletableError = Infallible;
    type RefreshPermanentError = Infallible;
    type RefreshError = Infallible;
    type ReportStreamError = WithMutexPoison<DispatchSelectorRefreshError<
        StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>
    >>;
    type Stream = DispatchSelector<
        Epochs,
        StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>,
        Chans::Stream,
        DispatchThreadCtx<Chans, Ctx>
    >;
    type Msgs = Arc<Mutex<LargeObjProto<
        InMsg,
        OutMsg,
        (),
        <Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags,
        Types
    >>>;
    type ChansConfig = ChansConfig;
    type ChansCreateError = ChansCreateError;
    type ChanShutdownRetry = Chans::StreamShutdownRetry;
    type ChanShutdownError = Chans::StreamShutdownError;
    type Chans = Chans;
    type PullError = <Chans::Stream as PullStream<LargeObjWrapper>>::PullError;
    type Recv = Arc<Mutex<LargeObjProto<
        InMsg,
        OutMsg,
        (),
        <Chans::Stream as LargeObjStream<DispatchThreadCtx<Chans, Ctx>>>::Frags,
        Types
    >>>;
    type RecvError = WithMutexPoison<LargeObjRecvError<
        Types::HashID,
        <Types::AuthNTypes as MsgAuthNTypes<InMsg>>::AuthNError,
        <Types::AuthNTypes as MsgAuthNTypes<InMsg>>::DecodeError,
        <Types::Recv as AuthNMsgRecv<Types::Prin, Types::AuthNMsg>>::RecvError,
        <<Chans::Stream as LargeObjStream<
            DispatchThreadCtx<Chans, Ctx>
        >>::Frags as Frags>::RecvReqError,
    >>;
    type ModeConfig = PrivateLargeObjModeConfig;
    type ModeCreateError = Infallible;
    type Mode = PrivateLargeObjPushMode<
        DispatchLargeObjPushModeTypes<
            Epochs, Types::Hash, Resolve,
            DispatchThreadCtx<Chans, Ctx>
        >,
        DispatchThreadCtx<Chans, Ctx>
    >;
}

impl<
    InMsg,
    OutMsg,
    Wrapper,
    MsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Msgs,
    Recv,
    Ctx
> PollThreadTypes<Ctx>
    for DatagramMulticastPollTypes<
        InMsg,
        OutMsg,
        Wrapper,
        MsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Msgs,
        Recv,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    OutMsg: Clone,
    MsgAuth: Create + MsgAuthN<InMsg, Wrapper>,
    MsgAuth::Config: Send,
    MsgAuth::SessionPrin: Send,
    MsgAuth::Prin: Eq + Hash,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<MsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamAdd<OutMsg, PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>
        + PullStream<Wrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        OutMsg,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default + Send,
    Recv: AuthNMsgRecv<MsgAuth::Prin, MsgAuth::AuthNMsg> + Send,
    Msgs: SharedMsgs<MulticastStreamIdx, OutMsg> + Send
{
    type Addr = Chans::Addr;
    type AuthNChan = Chans::Stream;
    type AuthNMsg = MsgAuth::AuthNMsg;
    type ChanShutdownError = Chans::StreamShutdownError;
    type ChanShutdownRetry = Chans::StreamShutdownRetry;
    type ChannelID = Chans::ChannelID;
    type ChannelParam = Chans::Param;
    type Chans = Chans;
    type ChansConfig = ChansConfig;
    type ChansCreateError = ChansCreateError;
    type InMsg = InMsg;
    type Mode = SharedDatagramPushMode<
        OutMsg,
        StreamMulticaster<
            MsgAuth::SessionPrin,
            StreamSelector<
                Epochs,
                Resolve,
                PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
            >,
            PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
        >,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >;
    type ModeConfig = SharedDatagramModeConfig;
    type ModeCreateError = Infallible;
    type MsgAuth = MsgAuth;
    type MsgAuthConfig = MsgAuth::Config;
    type MsgAuthCreateError = MsgAuth::CreateError;
    type MsgAuthError = MsgAuth::Error;
    type MsgPrin = MsgAuth::Prin;
    type Msgs = Msgs;
    type PullError = <Chans::Stream as PullStream<Wrapper>>::PullError;
    type PullStreams = StreamMulticastPullStreams<
        SelectedPullStreams<
            StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>,
            Chans::Stream
        >
    >;
    type Recv = Recv;
    type RecvError = Recv::RecvError;
    type RefreshCompletableError = ErrorSet<
        MulticastStreamIdx,
        RetryResult<Option<Instant>, Instant>,
        Infallible
    >;
    type RefreshError = ErrorSet<
        MulticastStreamIdx,
        RetryResult<Option<Instant>, Instant>,
        ThreadedStreamSelectorError<Resolve::AddrsError, Chans::ParamsError>
    >;
    type RefreshPermanentError = ErrorSet<
        MulticastStreamIdx,
        RetryResult<Option<Instant>, Instant>,
        ThreadedStreamSelectorError<Resolve::AddrsError, Chans::ParamsError>
    >;
    type RefreshRetry = Vec<RetryResult<Option<Instant>, Instant>>;
    type SessionPrin = MsgAuth::SessionPrin;
    type Stream = StreamMulticaster<
        MsgAuth::SessionPrin,
        StreamSelector<
            Epochs,
            Resolve,
            PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
        >,
        PollThreadCtx<MsgAuth::SessionPrin, Chans, Ctx>
    >;
    type StreamConfig = StreamMulticasterConfig<
        MsgAuth::SessionPrin,
        PartyConfig<
            Resolve::Config,
            Epochs::Config,
            String,
            Chans::OutNegoParam,
            Resolve::OriginConfig
        >
    >;
    type StreamCreateError =
        StreamSelectorCreateError<Resolve::CreateError, Epochs::CreateError>;
    type Wrapper = Wrapper;
}

impl<
    InMsg,
    OutMsg,
    LargeObjWrapper,
    LargeObjMsgAuth,
    Epochs,
    Chans,
    ChansConfig,
    ChansCreateError,
    Resolve,
    Types,
    Ctx
> PollThreadTypes<Ctx>
    for LargeObjMulticastPollTypes<
        InMsg,
        OutMsg,
        LargeObjWrapper,
        LargeObjMsgAuth,
        Epochs,
        Chans,
        ChansConfig,
        ChansCreateError,
        Resolve,
        Types,
        Ctx
    >
where
    Ctx: Send,
    Epochs: Create + Iterator,
    Epochs::Config: Default + Send,
    Epochs::Item: Clone + Debug + Display + Default + Eq,
    InMsg: Send,
    OutMsg: Clone + Send,
    LargeObjMsgAuth: Create
        + MsgAuthN<
            LargeObjMsg<Types::HashID>,
            LargeObjWrapper,
            Prin = Types::SessionPrin
        >,
    LargeObjMsgAuth::Config: Send,
    ChansConfig: Send,
    ChansCreateError: Debug + Display,
    Chans: for<'a> CreateWithParam<
            &'a mut ThreadInnerCtx<Ctx>,
            Config = ChansConfig,
            CreateError = ChansCreateError
        > + Channels<ThreadInnerCtx<Ctx>>
        + ChannelsListen<ThreadInnerCtx<Ctx>>
        + ChannelsShutdown<ThreadInnerCtx<Ctx>>,
    Chans::Stream: Clone
        + AuthNed<LargeObjMsgAuth::SessionPrin>
        + PushStream<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>
        + PushStreamPrivate<
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PushStreamAdd<
            LargeObjMsg<Types::HashID>,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + LargeObjOfferStream<
            Types::HashID,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        > + PullStream<LargeObjWrapper>,
    Chans::OutNegoParam: Clone
        + Default
        + for<'a> Deserialize<'a>
        + Eq
        + Hash
        + Serialize
        + Send,
    <Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::BatchID: Display,
    <Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags: Send,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::Frags as Frags>::Param: Send + Sync,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::StartBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamAdd<
        LargeObjMsg<Types::HashID>,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::AddError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::FinishBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CancelBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjStream<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushFragError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as LargeObjOfferStream<
        Types::HashID,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::PushOfferError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::SelectError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Completable: ScopedError,
    <<Chans::Stream as PushStreamPrivate<
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >>::CreateBatchError as RecoverableError>::Permanent:
        ErrorReportInfo<DenseItemID<Epochs::Item>>,
    Resolve: Addrs<Addr = Chans::Addr>
        + AddrsCreate<PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>>,
    Resolve::Config: Send,
    Resolve::Origin: Clone + Debug + Display + Eq + Hash + Send,
    Resolve::OriginConfig: Clone + Send,
    Resolve::Config: Clone + Default,
    LargeObjMsgAuth::SessionPrin: Send + Sync,
    Types: LargeObjProtoTypes<InMsg, OutMsg> + Send,
    Types::Hash: Clone + HashAlgo + Send,
    Types::HashID: Clone + Debug + Display + Hash + HashID + Eq + Send,
    Types::Decoder: Send,
    Types::Encoder: Send,
    Types::Msgs: Send,
    Types::IDs: Send,
    Types::MsgAuthN: Create + Send,
    Types::AuthNError: ScopedError,
    Types::SessionPrin: Send + Sync,
    Types::Recv: Send,
    <Types::MsgAuthN as Create>::Config: Send,
    <Types::MsgAuthN as MsgAuthN<InMsg, Types::Wrapper>>::Prin: Eq + Hash
{
    type Addr = Chans::Addr;
    type AuthNChan = Chans::Stream;
    type AuthNMsg = LargeObjMsgAuth::AuthNMsg;
    type ChanShutdownError = Chans::StreamShutdownError;
    type ChanShutdownRetry = Chans::StreamShutdownRetry;
    type ChannelID = Chans::ChannelID;
    type ChannelParam = Chans::Param;
    type Chans = Chans;
    type ChansConfig = ChansConfig;
    type ChansCreateError = ChansCreateError;
    type InMsg = LargeObjMsg<Types::HashID>;
    type Mode = SharedLargeObjPushMode<
        MulticastLargeObjPushModeTypes<
            LargeObjMsgAuth::SessionPrin,
            Epochs,
            Types::Hash,
            Resolve,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        >,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >;
    type ModeConfig = SharedLargeObjModeConfig;
    type ModeCreateError = Infallible;
    type MsgAuth = LargeObjMsgAuth;
    type MsgAuthConfig = <LargeObjMsgAuth as Create>::Config;
    type MsgAuthCreateError = <LargeObjMsgAuth as Create>::CreateError;
    type MsgAuthError = LargeObjMsgAuth::Error;
    type MsgPrin = Types::SessionPrin;
    type Msgs = Arc<
        Mutex<
            LargeObjProto<
                InMsg,
                OutMsg,
                MulticastStreamIdx,
                StreamMulticasterFrags<
                    <Chans::Stream as LargeObjStream<
                        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
                    >>::Frags
                >,
                Types
            >
        >
    >;
    type PullError = <Chans::Stream as PullStream<LargeObjWrapper>>::PullError;
    type PullStreams = StreamMulticastPullStreams<
        SelectedPullStreams<
            StreamID<Chans::Addr, Chans::ChannelID, Chans::Param>,
            Chans::Stream
        >
    >;
    type Recv = Arc<
        Mutex<
            LargeObjProto<
                InMsg,
                OutMsg,
                MulticastStreamIdx,
                StreamMulticasterFrags<
                    <Chans::Stream as LargeObjStream<
                        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
                    >>::Frags
                >,
                Types
            >
        >
    >;
    type RecvError = WithMutexPoison<LargeObjRecvError<
        Types::HashID,
        <Types::AuthNTypes as MsgAuthNTypes<InMsg>>::AuthNError,
        <Types::AuthNTypes as MsgAuthNTypes<InMsg>>::DecodeError,
        <Types::Recv as AuthNMsgRecv<Types::Prin, Types::AuthNMsg>>::RecvError,
        <StreamMulticasterFrags<
            <Chans::Stream as LargeObjStream<
                PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
            >>::Frags
        > as Frags>::RecvReqError,
    >>;
    type RefreshCompletableError = ErrorSet<
        MulticastStreamIdx,
        RetryResult<Option<Instant>, Instant>,
        Infallible
    >;
    type RefreshError = ErrorSet<
        MulticastStreamIdx,
        RetryResult<Option<Instant>, Instant>,
        ThreadedStreamSelectorError<Resolve::AddrsError, Chans::ParamsError>
    >;
    type RefreshPermanentError = ErrorSet<
        MulticastStreamIdx,
        RetryResult<Option<Instant>, Instant>,
        ThreadedStreamSelectorError<Resolve::AddrsError, Chans::ParamsError>
    >;
    type RefreshRetry = Vec<RetryResult<Option<Instant>, Instant>>;
    type SessionPrin = LargeObjMsgAuth::SessionPrin;
    type Stream = StreamMulticaster<
        LargeObjMsgAuth::SessionPrin,
        StreamSelector<
            Epochs,
            Resolve,
            PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
        >,
        PollThreadCtx<LargeObjMsgAuth::SessionPrin, Chans, Ctx>
    >;
    type StreamConfig = StreamMulticasterConfig<
        LargeObjMsgAuth::SessionPrin,
        PartyConfig<
            Resolve::Config,
            Epochs::Config,
            String,
            Chans::OutNegoParam,
            Resolve::OriginConfig
        >
    >;
    type StreamCreateError =
        StreamSelectorCreateError<Resolve::CreateError, Epochs::CreateError>;
    type Wrapper = LargeObjWrapper;
}
