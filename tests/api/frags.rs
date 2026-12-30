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

use std::ops::Range;

use constellation_common::retry::Retry;
use constellation_common::retry::RetryResult;
use constellation_streams::frags::FragReqAck;
use constellation_streams::frags::InboundFrags;
use constellation_streams::frags::OutboundFrags;

use crate::init;

#[test]
fn test_offer_frag_exact() {
    init();

    let mut frags = OutboundFrags::new(Retry::default(), vec![0; 16]);

    let first = frags.offer_frag(16).expect("Expected success");

    assert!(matches![first, RetryResult::Success((0, 16, _))]);
}

#[test]
fn test_offer_frag_short() {
    init();

    let mut frags = OutboundFrags::new(Retry::default(), vec![0; 8]);

    let first = frags.offer_frag(16).expect("Expected success");

    assert!(matches![first, RetryResult::Success((0, 8, _))]);
}

#[test]
fn test_offer_frag_multi() {
    init();

    let mut frags = OutboundFrags::new(Retry::default(), vec![0; 40]);

    let first = frags.offer_frag(16).expect("Expected success");

    assert!(matches![first, RetryResult::Success((0, 16, _))]);

    let second = frags.offer_frag(16).expect("Expected success");

    assert!(matches![second, RetryResult::Success((16, 16, _))]);

    let third = frags.offer_frag(16).expect("Expected success");

    assert!(matches![third, RetryResult::Success((32, 8, _))]);
}

#[test]
fn test_data_frags_exact() {
    init();

    let mut frags = OutboundFrags::new(Retry::default(), vec![0; 16]);
    let mut buf = [Range { start: 0, end: 0 }; 1];

    let first = frags.data_frags(&mut buf, 16).expect("Expected success");

    assert!(matches![first, RetryResult::Success(Some((1, _)))]);
    assert_eq!(&buf[0], &Range { start: 0, end: 16 });
}

#[test]
fn test_data_frags_short() {
    init();

    let mut frags = OutboundFrags::new(Retry::default(), vec![0; 8]);
    let mut buf = [Range { start: 0, end: 0 }; 1];

    let first = frags.data_frags(&mut buf, 16).expect("Expected success");

    assert!(matches![first, RetryResult::Success(Some((1, _)))]);
    assert_eq!(&buf[0], &Range { start: 0, end: 8 });
}

#[test]
fn test_data_frags_ack() {
    init();

    let mut frags = OutboundFrags::new(Retry::default(), vec![0; 16]);
    let mut buf = [Range { start: 0, end: 0 }; 1];

    frags.recv_ack(8, 4).expect("Expected success");

    let first = frags.data_frags(&mut buf, 16).expect("Expected success");

    assert!(matches![first, RetryResult::Success(Some((1, _)))]);
    assert_eq!(&buf[0], &Range { start: 0, end: 8 });
}

#[test]
fn test_data_frags_ack_exact() {
    init();

    let mut frags = OutboundFrags::new(Retry::default(), vec![0; 20]);
    let mut buf: [Range<usize>; 2] =
        std::array::from_fn(|_| Range { start: 0, end: 0 });

    frags.recv_ack(8, 4).expect("Expected success");

    let first = frags.data_frags(&mut buf, 16).expect("Expected success");

    assert!(matches![first, RetryResult::Success(Some((2, _)))]);
    assert_eq!(&buf[0], &Range { start: 0, end: 8 });
    assert_eq!(&buf[1], &Range { start: 12, end: 20 });
}

#[test]
fn test_data_frags_ack_long() {
    init();

    let mut frags = OutboundFrags::new(Retry::default(), vec![0; 24]);
    let mut buf: [Range<usize>; 2] =
        std::array::from_fn(|_| Range { start: 0, end: 0 });

    frags.recv_ack(8, 4).expect("Expected success");

    let first = frags.data_frags(&mut buf, 16).expect("Expected success");

    assert!(matches![first, RetryResult::Success(Some((2, _)))]);
    assert_eq!(&buf[0], &Range { start: 0, end: 8 });
    assert_eq!(&buf[1], &Range { start: 12, end: 20 });
}

#[test]
fn test_data_frags_ack_exact_wrap() {
    init();

    let mut frags = OutboundFrags::new(Retry::default(), vec![0; 20]);
    let mut buf: [Range<usize>; 2] =
        std::array::from_fn(|_| Range { start: 0, end: 0 });

    frags.recv_ack(8, 4).expect("Expected success");

    let first = frags.data_frags(&mut buf, 16).expect("Expected success");

    assert!(matches![first, RetryResult::Success(Some((2, _)))]);
    assert_eq!(&buf[0], &Range { start: 0, end: 8 });
    assert_eq!(&buf[1], &Range { start: 12, end: 20 });

    let second = frags.data_frags(&mut buf, 16).expect("Expected success");

    assert!(matches![second, RetryResult::Success(Some((2, _)))]);
    assert_eq!(&buf[0], &Range { start: 0, end: 8 });
    assert_eq!(&buf[1], &Range { start: 12, end: 20 });
}

#[test]
fn test_data_frags_ack_gap_wrap() {
    init();

    let mut frags = OutboundFrags::new(Retry::default(), vec![0; 24]);
    let mut buf: [Range<usize>; 2] =
        std::array::from_fn(|_| Range { start: 0, end: 0 });

    frags.recv_ack(8, 4).expect("Expected success");

    let first = frags.data_frags(&mut buf, 16).expect("Expected success");

    assert!(matches![first, RetryResult::Success(Some((2, _)))]);
    assert_eq!(&buf[0], &Range { start: 0, end: 8 });
    assert_eq!(&buf[1], &Range { start: 12, end: 20 });

    frags.recv_ack(20, 4).expect("Expected success");

    let second = frags.data_frags(&mut buf, 16).expect("Expected success");

    assert!(matches![second, RetryResult::Success(Some((2, _)))]);
    assert_eq!(&buf[0], &Range { start: 0, end: 8 });
    assert_eq!(&buf[1], &Range { start: 12, end: 20 });
}

#[test]
fn test_data_frags_ack_req_wrap() {
    init();

    let mut frags = OutboundFrags::new(Retry::default(), vec![0; 20]);
    let mut buf: [Range<usize>; 2] =
        std::array::from_fn(|_| Range { start: 0, end: 0 });

    frags.recv_ack(8, 4).expect("Expected success");

    let first = frags.data_frags(&mut buf, 16).expect("Expected success");

    assert!(matches![first, RetryResult::Success(Some((2, _)))]);
    assert_eq!(&buf[0], &Range { start: 0, end: 8 });
    assert_eq!(&buf[1], &Range { start: 12, end: 20 });

    frags.recv_need(8, 4).expect("Expected success");

    let second = frags.data_frags(&mut buf, 16).expect("Expected success");

    assert!(matches![second, RetryResult::Success(Some((1, _)))]);
    assert_eq!(&buf[0], &Range { start: 0, end: 16 });
}

#[test]
fn test_reqs_exact() {
    init();

    let retry = Retry::default();
    let mut frags = InboundFrags::new(16);
    let mut buf: [FragReqAck; 1] = std::array::from_fn(|_| FragReqAck::Req {
        range: Range { start: 0, end: 0 }
    });

    let first = frags.reqs_acks(&mut buf, &retry);

    assert!(matches![first, RetryResult::Success((1, _))]);
    assert_eq!(
        &buf[0],
        &FragReqAck::Ack {
            range: Range { start: 0, end: 16 }
        }
    );
}

#[test]
fn test_reqs_exact_recv_first() {
    init();

    let retry = Retry::default();
    let mut frags = InboundFrags::new(16);
    let mut buf: [FragReqAck; 2] = std::array::from_fn(|_| FragReqAck::Req {
        range: Range { start: 0, end: 0 }
    });

    frags.recv(0, &[0; 8]).expect("expected success");

    let first = frags.reqs_acks(&mut buf, &retry);

    assert!(matches![first, RetryResult::Success((2, _))]);
    assert_eq!(
        &buf[0],
        &FragReqAck::Req {
            range: Range { start: 0, end: 8 }
        }
    );
    assert_eq!(
        &buf[1],
        &FragReqAck::Ack {
            range: Range { start: 8, end: 16 }
        }
    );
}

#[test]
fn test_reqs_exact_recv_second() {
    init();

    let retry = Retry::default();
    let mut frags = InboundFrags::new(16);
    let mut buf: [FragReqAck; 2] = std::array::from_fn(|_| FragReqAck::Req {
        range: Range { start: 0, end: 0 }
    });

    frags.recv(8, &[0; 8]).expect("expected success");

    let first = frags.reqs_acks(&mut buf, &retry);

    assert!(matches![first, RetryResult::Success((2, _))]);
    assert_eq!(
        &buf[0],
        &FragReqAck::Ack {
            range: Range { start: 0, end: 8 }
        }
    );
    assert_eq!(
        &buf[1],
        &FragReqAck::Req {
            range: Range { start: 8, end: 16 }
        }
    );
}

#[test]
fn test_reqs_exact_recv_cont() {
    init();

    let retry = Retry::default();
    let mut frags = InboundFrags::new(16);
    let mut buf: [FragReqAck; 1] = std::array::from_fn(|_| FragReqAck::Req {
        range: Range { start: 0, end: 0 }
    });

    frags.recv(8, &[0; 8]).expect("expected success");

    let first = frags.reqs_acks(&mut buf, &retry);

    assert!(matches![first, RetryResult::Success((1, _))]);
    assert_eq!(
        &buf[0],
        &FragReqAck::Ack {
            range: Range { start: 0, end: 8 }
        }
    );

    let second = frags.reqs_acks(&mut buf, &retry);

    assert!(matches![second, RetryResult::Success((1, _))]);
    assert_eq!(
        &buf[0],
        &FragReqAck::Req {
            range: Range { start: 8, end: 16 }
        }
    );
}
