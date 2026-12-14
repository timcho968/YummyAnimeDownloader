use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use broadcast_core::stage::{Instant, Stage};
use broadcast_core::timescale::Timescale;
use broadcast_core::Profile;
use isobmff::writer::{Interleave, Layout, MovieHeader, Sink};
use isobmff::Limits;
use transmux::mux_stage::{MuxInput, MuxOutput};
use transmux::plan_pass::PlanPass;
use transmux::progressive::ProgressiveMuxStage;
use transmux::{DemuxEvent, StreamingTsDemux, TrackSpec, TsDemuxLimits};
use yummy_core::Bytes;

use crate::ports::{MediaPort, MuxError, MuxRequest, Muxed};

const MOVIE_TIMESCALE: u32 = 1000;

pub struct TransmuxMuxer;

#[async_trait]
impl MediaPort for TransmuxMuxer {
    async fn mux(&self, request: MuxRequest) -> Result<Muxed, MuxError> {
        tokio::task::spawn_blocking(move || mux_blocking(&request))
            .await
            .map_err(|error| MuxError::Corrupt(format!("mux task: {error}")))?
    }
}

fn mux_blocking(request: &MuxRequest) -> Result<Muxed, MuxError> {
    let specs = discover_tracks(&request.segments_dir)?;
    if specs.is_empty() {
        return Err(MuxError::Corrupt("в сегментах нет дорожек".to_owned()));
    }

    let limits = Limits::for_profile(Profile::Server);
    let timescale = Timescale::new(MOVIE_TIMESCALE)
        .ok_or_else(|| MuxError::Corrupt("bad timescale".to_owned()))?;

    let mut plan_pass = PlanPass::new(timescale, limits);
    for spec in &specs {
        plan_pass
            .feed(MuxInput::Track(Box::new(spec.clone())), Instant::ZERO)
            .map_err(mux_error)?;
    }
    let mut plan_error = None;
    feed_dir(&request.segments_dir, |event| {
        if plan_error.is_some() {
            return;
        }
        if let Some(input) = plan_input(event)
            && let Err(error) = plan_pass.feed(input, Instant::ZERO)
        {
            plan_error = Some(mux_error(error));
        }
    })?;
    if let Some(error) = plan_error {
        return Err(error);
    }
    plan_pass.finish().map_err(mux_error)?;
    let plan = plan_pass
        .poll()
        .ok_or_else(|| MuxError::Corrupt("план не построен".to_owned()))?;

    let layout = Layout::new(
        true,
        Interleave::ByDuration { millis: 500 },
        Sink::Seekable,
    );
    let movie = MovieHeader::new(timescale);
    let mut stage = ProgressiveMuxStage::new(plan, layout, movie, limits);
    for spec in &specs {
        stage
            .feed(MuxInput::Track(Box::new(spec.clone())), Instant::ZERO)
            .map_err(mux_error)?;
    }

    if let Some(parent) = request.output.parent() {
        std::fs::create_dir_all(parent).map_err(io_error)?;
    }
    let temp = request.output.with_extension("mp4.part");
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&temp)
        .map_err(io_error)?;

    let mut end = 0u64;
    let mut mux_error_slot = None;
    feed_dir(&request.segments_dir, |event| {
        if mux_error_slot.is_some() {
            return;
        }
        let input = match plan_input(event) {
            Some(input) => input,
            None => return,
        };
        if let Err(error) = stage.feed(input, Instant::ZERO) {
            mux_error_slot = Some(mux_error(error));
            return;
        }
        if let Err(error) = drain(&mut stage, &mut file, &mut end) {
            mux_error_slot = Some(error);
        }
    })?;
    if let Some(error) = mux_error_slot {
        let _ = std::fs::remove_file(&temp);
        return Err(error);
    }
    if let Err(error) = stage.finish() {
        let _ = std::fs::remove_file(&temp);
        return Err(mux_error(error));
    }
    if let Err(error) = drain(&mut stage, &mut file, &mut end) {
        let _ = std::fs::remove_file(&temp);
        return Err(error);
    }
    file.sync_all().map_err(io_error)?;
    drop(file);

    if end == 0 {
        let _ = std::fs::remove_file(&temp);
        return Err(MuxError::Corrupt("пустой mp4".to_owned()));
    }
    if request.output.exists() {
        std::fs::remove_file(&request.output).map_err(io_error)?;
    }
    std::fs::rename(&temp, &request.output).map_err(io_error)?;

    Ok(Muxed {
        bytes: Bytes(end),
    })
}

fn discover_tracks(dir: &Path) -> Result<Vec<TrackSpec>, MuxError> {
    let mut specs: Vec<TrackSpec> = Vec::new();
    feed_dir(dir, |event| match event {
        DemuxEvent::TrackAdded(spec) => specs.push(spec),
        DemuxEvent::TrackUpdated(spec) => {
            if let Some(known) = specs
                .iter_mut()
                .find(|known| known.track_id == spec.track_id)
            {
                *known = spec;
            }
        }
        _ => {}
    })?;
    Ok(specs)
}

fn feed_dir(
    dir: &Path,
    mut on_event: impl FnMut(DemuxEvent),
) -> Result<(), MuxError> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(io_error)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "ts"))
        .collect();
    files.sort();

    if files.is_empty() {
        return Err(MuxError::Corrupt("нет .ts сегментов".to_owned()));
    }

    let mut demux = StreamingTsDemux::new(TsDemuxLimits::for_profile(Profile::Server));
    let mut buffer = vec![0u8; 64 * 1024];
    for path in files {
        let mut file = File::open(&path).map_err(io_error)?;
        loop {
            let read = file.read(&mut buffer).map_err(io_error)?;
            if read == 0 {
                break;
            }
            demux.feed(&buffer[..read]).map_err(mux_error)?;
            while let Some(event) = demux.poll_event() {
                on_event(event);
            }
        }
    }
    demux.finish().map_err(mux_error)?;
    while let Some(event) = demux.poll_event() {
        on_event(event);
    }
    Ok(())
}

fn plan_input(event: DemuxEvent) -> Option<MuxInput> {
    match event {
        DemuxEvent::Sample { track_id, sample, .. } => Some(MuxInput::Sample {
            track: track_id,
            sample,
        }),
        DemuxEvent::Discontinuity { track, .. } => Some(MuxInput::Discontinuity { track }),
        _ => None,
    }
}

fn drain(
    stage: &mut ProgressiveMuxStage,
    file: &mut File,
    end: &mut u64,
) -> Result<(), MuxError> {
    while let Some(output) = stage.poll() {
        match output {
            MuxOutput::Bytes(bytes) => {
                file.seek(SeekFrom::Start(*end)).map_err(io_error)?;
                file.write_all(&bytes).map_err(io_error)?;
                *end += bytes.len() as u64;
            }
            MuxOutput::BytesAt { offset, bytes } => {
                file.seek(SeekFrom::Start(offset)).map_err(io_error)?;
                file.write_all(&bytes).map_err(io_error)?;
                *end = (*end).max(offset + bytes.len() as u64);
            }
            _ => {}
        }
    }
    Ok(())
}

fn io_error(error: std::io::Error) -> MuxError {
    MuxError::Io(error.to_string())
}

fn mux_error(error: transmux::Error) -> MuxError {
    let message = error.to_string();
    if format!("{error:?}").contains("Unsupported") || message.to_lowercase().contains("codec") {
        MuxError::Unsupported(message)
    } else {
        MuxError::Corrupt(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn remuxes_real_kodik_segments() {
        let segments_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ts");
        let temp = tempfile::tempdir().unwrap();
        let output = temp.path().join("episode.mp4");

        let muxed = mux_blocking(&MuxRequest {
            segments_dir,
            output: output.clone(),
        })
        .expect("mux must succeed");
        assert!(muxed.bytes.get() > 100_000);

        let size = std::fs::metadata(&output).unwrap().len();
        let mut file = File::open(&output).unwrap();
        let mp4 = mp4::Mp4Reader::read_header(&mut file, size).expect("parse mp4");
        assert_eq!(mp4.tracks().len(), 2, "video + audio");

        let video = mp4
            .tracks()
            .values()
            .find(|track| matches!(track.track_type(), Ok(mp4::TrackType::Video)))
            .expect("video track");
        assert_eq!(video.sample_count(), 432);
        let duration = video.duration().as_secs_f64();
        assert!((duration - 18.0).abs() < 1.0, "duration was {duration}");
    }
}
