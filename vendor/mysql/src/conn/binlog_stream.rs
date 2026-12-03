// Copyright (c) 2021 Anatoly Ikorsky
//
// Licensed under the Apache License, Version 2.0
// <LICENSE-APACHE or http://www.apache.org/licenses/LICENSE-2.0> or the MIT
// license <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. All files in the project carrying such notice may not be copied,
// modified, or distributed except according to those terms.

use mysql_common::{
    binlog::{
        consts::{BinlogChecksumAlg, BinlogVersion::Version4},
        events::{Event, TableMapEvent},
        EventStreamReader,
    },
    io::ParseBuf,
    packets::{ErrPacket, NetworkStreamTerminator, OkPacketDeserializer},
};

use crate::Conn;

/// Binlog event stream.
///
/// Stream initialization is lazy, i.e. binlog won't be requested until this stream is polled.
#[cfg_attr(docsrs, doc(cfg(feature = "binlog")))]
pub struct BinlogStream {
    conn: Option<Conn>,
    esr: EventStreamReader,
    semi_sync: bool,
    ack_requested: bool,
}

impl BinlogStream {
    /// Let a governed consumer own table maps without retaining a second copy.
    pub fn set_table_map_cache_enabled(&mut self, enabled: bool) {
        self.esr.set_table_map_cache_enabled(enabled);
    }
    /// `conn` is a `Conn` with `request_binlog` executed on it.
    pub(super) fn new(
        conn: Conn,
        checksum_alg: Option<BinlogChecksumAlg>,
        semi_sync: bool,
    ) -> Self {
        let mut esr = EventStreamReader::new(Version4);
        if let Some(algorithm) = checksum_alg {
            esr.set_checksum_alg(algorithm);
        }
        BinlogStream {
            conn: Some(conn),
            esr,
            semi_sync,
            ack_requested: false,
        }
    }

    /// Whether the last decoded event requested a semi-sync acknowledgement.
    pub fn ack_requested(&self) -> bool {
        self.ack_requested
    }

    /// Acknowledge a binlog position after the consumer has made it durable.
    pub fn send_semi_sync_ack(&mut self, file: &str, position: u64) -> crate::Result<()> {
        if !self.semi_sync {
            return Err(crate::error::DriverError::UnexpectedPacket.into());
        }
        let conn = self
            .conn
            .as_mut()
            .ok_or(crate::error::DriverError::UnexpectedPacket)?;
        let mut payload = Vec::with_capacity(9 + file.len());
        payload.push(0xef);
        payload.extend_from_slice(&position.to_le_bytes());
        payload.extend_from_slice(file.as_bytes());
        // ACK frames have their own sequence space, even when the ACK is
        // deferred until a later event makes the requested position durable.
        let previous = conn
            .stream_mut()
            .codec_mut()
            .replace_plain_seq_id(0)
            .ok_or(crate::error::DriverError::UnexpectedPacket)?;
        let result = conn.write_packet(&mut payload.as_slice());
        conn.stream_mut().codec_mut().replace_plain_seq_id(previous);
        result
    }

    /// Returns a table map event for the given table id.
    pub fn get_tme(&self, table_id: u64) -> Option<&TableMapEvent<'static>> {
        self.esr.get_tme(table_id)
    }
}

impl Iterator for BinlogStream {
    type Item = crate::Result<Event>;

    fn next(&mut self) -> Option<Self::Item> {
        self.ack_requested = false;
        let conn = self.conn.as_mut()?;

        let packet = match conn.read_packet() {
            Ok(packet) => packet,
            Err(err) => {
                self.conn = None;
                return Some(Err(err));
            }
        };

        let first_byte = packet.first().copied();

        if first_byte == Some(255) {
            if let Ok(ErrPacket::Error(err)) = ParseBuf(&packet).parse(conn.0.capability_flags) {
                self.conn = None;
                return Some(Err(crate::Error::MySqlError(From::from(err))));
            }
        }

        if first_byte == Some(254)
            && packet.len() < 8
            && ParseBuf(&packet)
                .parse::<OkPacketDeserializer<NetworkStreamTerminator>>(conn.0.capability_flags)
                .is_ok()
        {
            self.conn = None;
            return None;
        }

        if first_byte == Some(0) {
            let mut event_data = &packet[1..];
            if self.semi_sync {
                let [0xef, flags, data @ ..] = event_data else {
                    self.conn = None;
                    return Some(Err(crate::error::DriverError::UnexpectedPacket.into()));
                };
                self.ack_requested = flags & 1 != 0;
                if self.ack_requested {
                    // The sender restarts its sequence immediately after a
                    // frame requesting an ACK, independently of ACK arrival.
                    conn.stream_mut().codec_mut().replace_plain_seq_id(1);
                }
                event_data = data;
            }
            match self.esr.read(event_data) {
                Ok(event) => Some(Ok(event?)),
                Err(err) => Some(Err(err.into())),
            }
        } else {
            self.conn = None;
            Some(Err(crate::error::DriverError::UnexpectedPacket.into()))
        }
    }
}
