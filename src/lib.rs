//! PyO3 Rust accelerator (`fastvc._core`) for ultra-fast Telegram voice streaming.
//!
//! Exposes:
//! - [`PrebufEngine`]: 8-worker parallel HTTP Range pre-buffer with proxy fallback,
//!   loopback HTTP bridge (for ffmpeg/video fallback), and zero-copy in-memory
//!   WebM/Opus packet readers.
//! - [`OpusStream`]: incremental pure-Rust WebM/Opus demuxer yielding raw Opus
//!   frames + exact RFC 6716 durations directly from RAM (zero `ffmpeg`/`ffprobe`).
//! - [`opus_packet_duration_us`]: fast RFC 6716 TOC duration decoder.
//! - [`demux_webm_opus_bytes`]: in-memory WebM/Opus demux helper for tests/buffers.

pub mod prebuf;
pub mod webm_opus;

use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use tokio::runtime::Runtime;
use tokio::sync::Mutex;

use crate::prebuf::{PrebufHub, PrebufReader};
use crate::webm_opus::{DemuxError, SliceChunkSource, WebmOpusDemuxer};

fn runtime() -> &'static Runtime {
    static RT: OnceLock<Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("fastvc-rt")
            .build()
            .expect("fastvc tokio runtime")
    })
}

/// Incremental pure-Rust WebM/Opus packet stream backed by [`PrebufHub`] RAM chunks.
#[pyclass]
pub struct OpusStream {
    inner: Arc<Mutex<Option<WebmOpusDemuxer<PrebufReader>>>>,
    prebuf_url: String,
    channels: Arc<std::sync::atomic::AtomicU8>,
}

#[pymethods]
impl OpusStream {
    /// Loopback HTTP URL corresponding to the same buffered stream (usable for ffmpeg fallback).
    #[getter]
    fn prebuf_url(&self) -> &str {
        &self.prebuf_url
    }

    /// Parsed channel count (`1` or `2`) once [`read_header`] has succeeded.
    #[getter]
    fn channels(&self) -> u8 {
        self.channels.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Parse EBML/Tracks header and return channel count.
    /// Raises `ValueError` if the stream is not WebM/Opus (caller should fall back to ffmpeg).
    fn read_header(&self, py: Python<'_>) -> PyResult<u8> {
        let inner = Arc::clone(&self.inner);
        let ch_cell = Arc::clone(&self.channels);
        py.allow_threads(move || {
            runtime().block_on(async move {
                let mut guard = inner.lock().await;
                let demux = guard
                    .as_mut()
                    .ok_or_else(|| PyRuntimeError::new_err("OpusStream is closed"))?;
                match demux.read_header().await {
                    Ok(info) => {
                        let ch = info.channels;
                        ch_cell.store(ch, std::sync::atomic::Ordering::Relaxed);
                        Ok(ch)
                    }
                    Err(DemuxError::NotWebmOpus(msg)) => Err(PyValueError::new_err(msg)),
                    Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
                }
            })
        })
    }

    /// Read the next raw Opus packet as `(bytes, duration_us)`, or `None` on EOF.
    fn next_packet(&self, py: Python<'_>) -> PyResult<Option<(Py<PyBytes>, u64)>> {
        let inner = Arc::clone(&self.inner);
        let pkt = py.allow_threads(move || {
            runtime().block_on(async move {
                let mut guard = inner.lock().await;
                let Some(demux) = guard.as_mut() else {
                    return Ok::<Option<(Bytes, u64)>, PyErr>(None);
                };
                match demux.next_packet().await {
                    Ok(Some(p)) => Ok(Some((p.data, p.duration.as_micros() as u64))),
                    Ok(None) => Ok(None),
                    Err(DemuxError::NotWebmOpus(msg)) => Err(PyValueError::new_err(msg)),
                    Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
                }
            })
        })?;
        Ok(pkt.map(|(data, dur_us)| (PyBytes::new(py, &data).unbind(), dur_us)))
    }

    /// Close the demuxer and release its RAM reader handle.
    fn close(&self, py: Python<'_>) {
        let inner = Arc::clone(&self.inner);
        py.allow_threads(move || {
            runtime().block_on(async move {
                let mut guard = inner.lock().await;
                *guard = None;
            });
        });
    }
}

/// Parallel HTTP Range pre-buffer hub with automatic proxy failover and loopback HTTP bridge.
#[pyclass]
#[derive(Clone)]
pub struct PrebufEngine {
    hub: PrebufHub,
}

#[pymethods]
impl PrebufEngine {
    #[new]
    fn new() -> Self {
        Self {
            hub: PrebufHub::new(),
        }
    }

    /// Bind the local loopback HTTP bridge (idempotent) and return its TCP port.
    fn ensure_started(&self, py: Python<'_>) -> PyResult<u16> {
        let hub = self.hub.clone();
        py.allow_threads(move || {
            runtime()
                .block_on(hub.ensure_started())
                .ok_or_else(|| PyRuntimeError::new_err("failed to start loopback prebuffer"))
        })
    }

    /// Begin parallel Range prefetching immediately and return the loopback HTTP URL.
    #[pyo3(signature = (primary_url, fallback_url=None))]
    fn start_stream(
        &self,
        py: Python<'_>,
        primary_url: String,
        fallback_url: Option<String>,
    ) -> PyResult<String> {
        let hub = self.hub.clone();
        py.allow_threads(move || {
            runtime()
                .block_on(hub.start_stream(primary_url, fallback_url))
                .ok_or_else(|| PyRuntimeError::new_err("failed to start prebuf stream"))
        })
    }

    /// Subscribe a pure-Rust [`OpusStream`] reader to an already-started `prebuf_url`.
    fn open_opus_reader(&self, prebuf_url: &str) -> PyResult<OpusStream> {
        let reader = self
            .hub
            .subscribe_reader(prebuf_url)
            .ok_or_else(|| PyValueError::new_err("unknown or expired prebuf_url"))?;
        Ok(OpusStream {
            inner: Arc::new(Mutex::new(Some(WebmOpusDemuxer::new(reader)))),
            prebuf_url: prebuf_url.to_string(),
            channels: Arc::new(std::sync::atomic::AtomicU8::new(2)),
        })
    }

    /// Convenience helper: start parallel prefetching and immediately return an [`OpusStream`].
    #[pyo3(signature = (primary_url, fallback_url=None))]
    fn open_opus_stream(
        &self,
        py: Python<'_>,
        primary_url: String,
        fallback_url: Option<String>,
    ) -> PyResult<OpusStream> {
        let url = self.start_stream(py, primary_url, fallback_url)?;
        self.open_opus_reader(&url)
    }
}

/// Return the RFC 6716 packet duration in microseconds for a single raw Opus packet.
#[pyfunction]
fn opus_packet_duration_us(packet: &[u8]) -> u64 {
    webm_opus::opus_packet_duration(packet).as_micros() as u64
}

/// Demux an in-memory WebM/Opus buffer and return `(channels, [(packet_bytes, duration_us), ...])`.
#[pyfunction]
fn demux_webm_opus_bytes(
    py: Python<'_>,
    data: &[u8],
) -> PyResult<(u8, Vec<(Py<PyBytes>, u64)>)> {
    let buf = Bytes::copy_from_slice(data);
    let (channels, packets) = py.allow_threads(move || {
        runtime().block_on(async move {
            let source = SliceChunkSource::new(buf, 16 * 1024);
            let mut demux = WebmOpusDemuxer::new(source);
            let ch = demux.read_header().await.map_err(|e| match e {
                DemuxError::NotWebmOpus(msg) => PyValueError::new_err(msg),
                other => PyRuntimeError::new_err(other.to_string()),
            })?.channels;
            let mut out = Vec::new();
            while let Some(pkt) = demux
                .next_packet()
                .await
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
            {
                out.push((pkt.data, pkt.duration.as_micros() as u64));
            }
            Ok::<(u8, Vec<(Bytes, u64)>), PyErr>((ch, out))
        })
    })?;
    let py_packets = packets
        .into_iter()
        .map(|(b, d)| (PyBytes::new(py, &b).unbind(), d))
        .collect();
    Ok((channels, py_packets))
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PrebufEngine>()?;
    m.add_class::<OpusStream>()?;
    m.add_function(wrap_pyfunction!(opus_packet_duration_us, m)?)?;
    m.add_function(wrap_pyfunction!(demux_webm_opus_bytes, m)?)?;
    Ok(())
}
