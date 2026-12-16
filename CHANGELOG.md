# Changelog

## 0.12.0

Voice calls in 14 languages. Additive: `language=None` and the `ar` / `en` you already send behave as before.

Changed
* `client.avatar.connect(language=...)`, `build_session(language=...)`, `talk(language=...)` and `newera talk --language`
  accept `ar de el en es fr it ja ko nl pl pt vi zh` (any case, a region suffix such as `pt-BR` is read as `pt`) and
  `"auto"`. Before, only `ar` and `en` were accepted and anything else raised `ValueError`. Another value still raises
  `ValueError` before a request is sent.
* With no language (the default, or `"auto"`) the call follows whatever language the caller speaks, turn by turn, in
  any of the 14 languages; before, it chose between Arabic and English only.
* `newera.LANGUAGES` lists the 14 codes. Needs the Newera Core release that accepts them (an older server answers a
  language other than `ar` / `en` with an `invalid_value` error event).

## 0.11.0

Word-level timestamps in speech to text. Additive: existing calls behave as before. Needs the Newera Core release that
accepts `response_format="verbose_json"` for `newera-stt` (an older server refuses it with `InvalidRequest`).

Added
* `client.audio.transcribe(..., response_format="verbose_json", timestamp_granularities=["word"])`: `Transcription.words`
  is a list of `TranscriptionWord(word, start, end)`, times in seconds from the start of your clip (about 80 ms
  resolution). `Transcription` also gains `language` (the code you sent, `"auto"` when you left it to detection),
  `duration` and `segments` (always `[]`: segment timestamps are not available); all default to empty/None for
  `json` and `text`.
* `timestamp_granularities` takes `"word"` and `"segment"`, and only with `verbose_json`; anything else raises
  `ValueError` before a request is sent.
* `examples/stt_file.py --words` prints each word with its times.

## 0.10.2

Documentation only; no code change. Speech to text now detects the language when it is left out and reads 14 languages.

Changed
* `client.audio.transcribe`: the docstring, README and example no longer say the language is not detected. Leave `language`
  out to detect it, or send one of `ar de el en es fr it ja ko nl pl pt vi zh`; files may be up to 25 MB and 60 minutes.
  `prompt` is still accepted and has no effect. Streaming transcription still takes `ar` or `en`.

## 0.10.1

Per-word `approximate`. Additive and backward compatible: older servers do not send the field and it reads False.

Added
* `Word.approximate` (default `False`): True when that word's time was estimated between the measured words around it,
  not measured. `LineWords.approximate` is now True when at least one word was estimated (all of them when nothing could
  be measured). Needs the Newera Core release that sends the per-word field.

## 0.10.0

Word timings in render-text. Additive: nothing changes for existing code except that the new event arrives (an event type
older versions report as `OtherEvent`). Needs the Newera Core release that sends `avatar.line.words`.

Added
* `Word(word, start_ms, end_ms)` and `LineWords(line_id, piece_index, words, approximate)` (`avatar.line.words`): the words
  of a voiced piece with their times on the line's own clock (the clock of `LinePiece`). In `call.events()`,
  `call.on_line_words(callback)` and `line.words`. `approximate=True` means the times are an even spread over the piece.
* `connect(..., word_timings=False)` turns the event off for the call (render-text only; on by default).

## 0.9.0

Speech to text. Additive: nothing changes for existing code. Uses `POST /v1/audio/transcriptions` and
`wss://.../v1/audio/transcriptions/stream` of the `newera-stt` model.

Added
* `await client.audio.transcribe(file, *, language=None, prompt=None, vad=True, response_format="json", temperature=None)`
  -> `Transcription(text, audio_seconds)`. `file` is a path, bytes or a binary file object. `audio_seconds` comes from
  the `x-newera-audio-seconds` header (None if absent). `vad=True` returns `""` for a clip without speech. API errors raise the
  existing exceptions (`AuthenticationError`, `InsufficientQuota`, `NotEnabled`, `RateLimited`, `InvalidRequest`).
* `client.audio.transcribe_stream(language=None, sample_rate=16000, on_segment=None)`: an async context manager with
  `send(pcm)`, `commit()`, `send_wav(path, realtime=True)`, `result()` and async iteration of typed events `stt.SpeechStarted`,
  `stt.SpeechStopped`, `Segment`, `Done`, `StreamError` (a problem that does not end the stream). Refusals at connect raise
  the typed exception (close codes 4400 to 4503). Also `stt.wav_info()` and `stt.wav_chunks()`.
* README section "Speech to text"; examples `stt_file.py` and `stt_stream.py`.

## 0.8.0

Streamed text lines, per-line voice options, piece timing and streaming speech. Additive: nothing changes for existing
code. Needs the Newera Core release that has `avatar.line.text.delta`, `avatar.line.piece` and `stream` on
`/v1/audio/speech`.

Added
* render-text: `call.start_text_line(line_id=None, *, voice, quality, normalize, pronunciations) -> Line` with
  `await line.append_text(text)` / `await line.stream_text(iterable_or_async_iterator)` / `await line.end()`, and
  `await call.stream_text(chunks, line_id=None, **options)` for a whole line from a stream. The avatar starts speaking
  after the first clause, while the rest of the text is still arriving. Events `avatar.line.text.delta` and
  `avatar.line.text.end`.
* `speak(...)` and the streamed lines take `quality` ("instant", "balanced", "studio"), `normalize` (default on: numbers,
  times and amounts are read as words in the language of each sentence) and `pronunciations={"word": "respelling"}`.
  `connect(..., quality=, normalize=, pronunciations=)` sets the defaults of every line (render-text only; sent as
  `voice_quality`, `normalize`, `pronunciations` of the session).
* `<break time="500ms"/>` in the text is a pause of exactly that length.
* `LinePiece(line_id, index, text, start_ms, end_ms)` (`avatar.line.piece`): a piece of a line was voiced, with its times on
  the line's own clock. In `call.events()`, `call.on_line_piece(callback)` and `line.pieces`.
* `client.audio.speech(input, *, model="newera-tts", voice, quality, normalize, pronunciations, response_format, speed,
  language, stream=False)`: the audio as bytes, or with `stream=True` an async iterator of audio chunks that arrive as they
  are voiced (`pcm` raw, `wav` with an open-length streaming header). Stopping the iteration closes the connection.
  `AvatarError("stream_interrupted")` when a stream is cut after its first chunk.
* New error classes by code: `unknown_line`, `line_closed`, `invalid_quality`, `invalid_pronunciations` are `LineError`.
* README sections "Text that streams in, line options and following the speech" and "Text to speech"; examples
  `avatar_stream_text.py` and `speech_stream.py`.

## 0.7.0

Join your own LiveKit room. Additive, nothing changes for existing code. Needs the server side that accepts
`avatar_livekit` and your LiveKit host enabled by Newera for the account.

Added
* `connect(..., livekit_room=LiveKitJoin(url, token, publish_on_behalf=None) | dict)`: the avatar joins your room with the
  identity in your token and publishes its video and audio there. Sent in the first `session.update` as `avatar_livekit`.
  Needs `transport="livekit"` (`ValueError` otherwise). The token is hidden from `repr()`, never logged, and dropped after
  it is sent.
* `call.livekit` for such a call: `LiveKitRoom` with `byo=True`, the avatar's `identity`, and an empty `token` (no viewer
  token for a Newera room). New field `LiveKitRoom.byo`.
* `ByoRefused` (an `InvalidRequest`, with `.code`) for `byo_not_enabled`, `byo_host_not_allowed`, `invalid_livekit_url`,
  `invalid_livekit_token`, `invalid_livekit`, `avatar_locked`.
* `avatar.livekit.disconnected` as `LiveKitDisconnected` (`.reason`), `call.on_livekit_disconnected(callback)` and
  `call.livekit_disconnected`; the call then ends normally (close 1000 `livekit_room_disconnected`).
* README section "Join your own LiveKit room" (minting the token with `livekit-api`); `examples/avatar_own_room.py`.
* The SDK still has no dependency on the LiveKit packages.

## 0.6.0

**Behaviour change: the default transport of the avatar is now `livekit`.**

Until 0.5.0 a call sent the avatar's video and audio as `response.video.chunk` events on the WebSocket. From 0.6.0,
`client.avatar.connect(...)` asks for `transport="livekit"` by default: the video (H.264) and the voice are published in
a LiveKit (WebRTC) room, and nothing arrives as video on the socket. `call.livekit` has what a browser or app needs to join
(`url`, `token`, `room`, `identity`, `avatar_identity`, `video`, `audio`, `data_topics`) with any LiveKit client SDK. Lines,
audio, interrupts and the events (line started and done, errors) work as before on the socket.

**To keep the old behaviour, pass `transport="websocket"`:**

```python
async with client.avatar.connect(avatar="lama", mode="render-text", record=True, transport="websocket") as call:
    ...
```

Everything that needs the video on the socket raises `WrongTransport` (an `AvatarError`) on a livekit call, with a message
that says to use `transport="websocket"`: `record=True`, `save_mp4()`, `save_h264()`, `save_frames()`, `save_wav()`,
`call.frames()`, `call.units()`, `call.audio()`, `call.request_keyframe()`, `reply.frames`, `reply.units`, `reply.audio` and
`LipSyncPlayer`. `newera avatar` and `talk()` still play the frames, so they use the websocket transport.

Added
* `connect(..., transport="livekit"|"websocket")`, default `"livekit"`; `call.transport`; `call.livekit` (`LiveKitRoom`);
  `AvatarReady.transport` and `AvatarReady.livekit`; `video_format` is `"webrtc"` on a livekit call.
* `create_session(..., transport=...)`, kept in `ClientSecret.transport` and in `as_dict()`; `connect(client_secret=...)`
  uses the secret's transport. The socket URL always says the transport.
* `TransportUnavailable` (`transport_unavailable`: connect with `transport="websocket"` or retry), `WrongTransport`,
  `avatar_render_stalled` as an `AvatarUnavailable`, `invalid_transport` as an `InvalidRequest`.
* README: a Transport section with a Python example and a browser snippet; `examples/avatar_livekit.py`.

Changed
* The examples that save an MP4 or play frames pass `transport="websocket"`; `avatar_server_token.py` takes `?transport=`
  (default `livekit`) and `?mode=`.
* With livekit the SDK does not need PyAV to open a call, and sends no `video_format`.
* The SDK has no dependency on the LiveKit packages: it only passes the room's `url` and `token` on.

## 0.5.0

H.264 video by default, `output="original"|"square"`, PyAV as a dependency, `H264Decoder`, `save_mp4` without re-encoding.
See the README release notes and the GitHub releases for older versions.
