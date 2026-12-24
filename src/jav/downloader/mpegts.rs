//! Join MPEG-TS segments without creating false continuity errors.
//!
//! Every packet carries a 4-bit counter for its PID. Segments muxed on their own
//! restart those counters, so ffmpeg marks intact packets as corrupt at the
//! joins. Each segment's counters are shifted to follow the previous segment.
//! Gaps inside a segment are real damage, so they are kept and recorded.

use std::fs::File;
use std::io::{Read, Write};

use super::merge::copy_while;

const PACKET: usize = 188;
const SYNC: u8 = 0x47;
const NULL_PID: usize = 0x1fff;
const CHUNK: usize = PACKET * 4096;
const MAX_LISTED_FAULTS: usize = 5;

#[derive(Debug, Clone, Copy, Default)]
struct Pid {
    /// Last counter written, carried across segments.
    last: Option<u8>,
    /// Shift for the current segment, fixed by the PID's first packet in it.
    shift: Option<u8>,
}

#[derive(Debug)]
pub(super) struct Joiner {
    pids: Vec<Pid>,
    realigned: usize,
    faults: usize,
    listed: Vec<String>,
}

impl Joiner {
    pub(super) fn new() -> Self {
        Self {
            pids: vec![Pid::default(); NULL_PID + 1],
            realigned: 0,
            faults: 0,
            listed: Vec::new(),
        }
    }

    /// Append one segment and return its size. Other formats are copied as is.
    pub(super) fn append(
        &mut self,
        segment: usize,
        source: &File,
        output: &mut impl Write,
        running: impl Fn() -> bool,
    ) -> anyhow::Result<u64> {
        let mut buffer = Vec::with_capacity(CHUNK);
        let mut total = 0;
        loop {
            let wanted = CHUNK - buffer.len();
            let read = source.take(wanted as u64).read_to_end(&mut buffer)?;
            if total == 0 {
                if !is_mpegts(&buffer) {
                    self.pids.fill(Pid::default());
                    output.write_all(&buffer)?;
                    return Ok(read as u64 + copy_while(source, output, running)?);
                }
                self.pids.iter_mut().for_each(|pid| pid.shift = None);
            }
            total += read as u64;
            let eof = read < wanted;
            let processed = self.realign(segment, &mut buffer, eof);
            output.write_all(&buffer[..processed])?;
            buffer.drain(..processed);
            if eof {
                return Ok(total);
            }
            anyhow::ensure!(running(), "merge interrupted");
        }
    }

    /// Shift counters in place. Returns the length that is ready to write; an
    /// incomplete packet waits for the next chunk unless this is the last one.
    fn realign(&mut self, segment: usize, data: &mut [u8], eof: bool) -> usize {
        let mut at = 0;
        while at < data.len() {
            if data[at] != SYNC {
                self.fault(|| format!("segment {segment}: lost packet sync"));
                let next = (at + 1..data.len()).find(|&i| {
                    data[i] == SYNC && data.get(i + PACKET).is_none_or(|&byte| byte == SYNC)
                });
                let Some(next) = next else {
                    return data.len();
                };
                at = next;
            }
            let Some(packet) = data.get_mut(at..at + PACKET) else {
                if !eof {
                    return at;
                }
                self.fault(|| format!("segment {segment}: ends inside a packet"));
                return data.len();
            };
            at += PACKET;
            self.realign_packet(segment, packet);
        }
        data.len()
    }

    fn realign_packet(&mut self, segment: usize, packet: &mut [u8]) {
        let pid = usize::from(u16::from_be_bytes([packet[1] & 0x1f, packet[2]]));
        if pid == NULL_PID {
            return;
        }
        let transport_error = packet[1] & 0x80 != 0;
        // Only packets with a payload advance the counter.
        let step = packet[3] >> 4 & 1;
        let discontinuity = packet[3] & 0x20 != 0 && packet[4] > 0 && packet[5] & 0x80 != 0;
        let original = packet[3] & 0x0f;

        let state = &mut self.pids[pid];
        let expected = state.last.map(|last| (last + step) & 0x0f);
        let shift = *state.shift.get_or_insert_with(|| {
            let shift = expected.map_or(0, |expected| expected.wrapping_sub(original) & 0x0f);
            self.realigned += usize::from(shift != 0);
            shift
        });
        let counter = (original + shift) & 0x0f;
        packet[3] = packet[3] & 0xf0 | counter;
        state.last = Some(counter);

        if let Some(expected) = expected
            && expected != counter
            && !discontinuity
        {
            self.fault(|| {
                format!("segment {segment} PID {pid:#x}: counter {counter}, expected {expected}")
            });
        }
        if transport_error {
            self.fault(|| format!("segment {segment} PID {pid:#x}: transport error flag"));
        }
    }

    fn fault(&mut self, describe: impl FnOnce() -> String) {
        self.faults += 1;
        if self.listed.len() < MAX_LISTED_FAULTS {
            self.listed.push(describe());
        }
    }
}

impl std::fmt::Display for Joiner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.faults == 0 {
            f.write_str("no packet faults inside segments")?;
        } else {
            write!(
                f,
                "{} packet fault(s) inside segments [{}",
                self.faults,
                self.listed.join("; ")
            )?;
            if self.faults > self.listed.len() {
                f.write_str("; …")?;
            }
            f.write_str("]")?;
        }
        write!(f, ", {} counter(s) realigned at joins", self.realigned)
    }
}

fn is_mpegts(data: &[u8]) -> bool {
    data.first() == Some(&SYNC) && data.get(PACKET).is_none_or(|&byte| byte == SYNC)
}
