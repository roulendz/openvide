/**
 * Push-to-talk batch transcription via a self-hosted whisperX REST endpoint.
 *
 * whisperX is async: POST audio -> {identifier} -> poll /task/{id} until completed.
 * No realtime streaming, so this provider records the whole utterance, uploads
 * once on stop, polls for the result, and emits a single final transcript.
 *
 * Spec: https://github.com/pavelzbornik/whisperX-FastAPI (OpenAPI: /openapi.json)
 */

import type { Store } from '../state/store';

interface WhisperXSession {
  recorder: MediaRecorder;
  stream: MediaStream;
  chunks: Blob[];
  abort: AbortController;
  store: Store;
  endpoint: string;
  bearer: string;
  language: string;
  cancelled: boolean;
  pollTimer: ReturnType<typeof setTimeout> | null;
}

let activeSession: WhisperXSession | null = null;

function bcp47ToWhisper(lang: string): string {
  const lower = (lang || '').toLowerCase().trim();
  if (!lower) return 'en';
  return lower.split('-')[0] || 'en';
}

function pickMimeType(): string {
  const candidates = ['audio/webm;codecs=opus', 'audio/webm', 'audio/ogg;codecs=opus', 'audio/mp4'];
  for (const t of candidates) {
    if (typeof MediaRecorder !== 'undefined' && MediaRecorder.isTypeSupported?.(t)) return t;
  }
  return '';
}

function extractTranscript(result: unknown): string {
  if (!result) return '';
  if (typeof result === 'string') return result.trim();
  const obj = result as { text?: unknown; segments?: unknown };
  if (typeof obj.text === 'string') return obj.text.trim();
  if (Array.isArray(obj.segments)) {
    return obj.segments
      .map((seg) => (seg && typeof (seg as { text?: unknown }).text === 'string' ? (seg as { text: string }).text : ''))
      .join(' ')
      .replace(/\s+/g, ' ')
      .trim();
  }
  return '';
}

function authHeaders(bearer: string): Record<string, string> {
  return bearer ? { Authorization: `Bearer ${bearer}` } : {};
}

async function uploadAudio(session: WhisperXSession, blob: Blob): Promise<string> {
  const form = new FormData();
  const ext = blob.type.includes('mp4') ? 'm4a' : 'webm';
  form.append('file', blob, `recording.${ext}`);

  const url = new URL('/speech-to-text', session.endpoint);
  url.searchParams.set('language', session.language);
  url.searchParams.set('task', 'transcribe');

  const res = await fetch(url.toString(), {
    method: 'POST',
    body: form,
    headers: authHeaders(session.bearer),
    signal: session.abort.signal,
  });
  if (!res.ok) {
    throw new Error(`whisperX upload failed (${res.status} ${res.statusText})`);
  }
  const json = (await res.json()) as { identifier?: string };
  if (!json.identifier) {
    throw new Error('whisperX upload returned no identifier');
  }
  return json.identifier;
}

async function pollResult(session: WhisperXSession, identifier: string): Promise<string> {
  const taskUrl = new URL(`/task/${identifier}`, session.endpoint).toString();
  const deadline = Date.now() + 120_000;
  while (Date.now() < deadline) {
    if (session.cancelled || session.abort.signal.aborted) {
      throw new Error('Cancelled');
    }
    const res = await fetch(taskUrl, { headers: authHeaders(session.bearer), signal: session.abort.signal });
    if (!res.ok) {
      throw new Error(`whisperX task poll failed (${res.status})`);
    }
    const json = (await res.json()) as { status?: string; result?: unknown; error?: string | null };
    if (json.status === 'completed') {
      return extractTranscript(json.result);
    }
    if (json.status === 'failed') {
      throw new Error(json.error || 'whisperX task failed');
    }
    await new Promise<void>((resolve, reject) => {
      session.pollTimer = setTimeout(resolve, 750);
      session.abort.signal.addEventListener('abort', () => reject(new Error('Cancelled')), { once: true });
    });
  }
  throw new Error('whisperX transcription timed out');
}

async function transcribeAndDispatch(session: WhisperXSession, blob: Blob): Promise<void> {
  try {
    const identifier = await uploadAudio(session, blob);
    const text = await pollResult(session, identifier);
    if (session.cancelled) return;
    if (!text) {
      session.store.dispatch({ type: 'VOICE_ERROR', error: 'whisperX returned empty transcript' });
      return;
    }
    session.store.dispatch({ type: 'VOICE_FINAL', text });
  } catch (err) {
    if (session.cancelled) return;
    session.store.dispatch({
      type: 'VOICE_ERROR',
      error: err instanceof Error ? err.message : 'whisperX transcription failed',
    });
  } finally {
    if (activeSession === session) activeSession = null;
  }
}

export async function startWhisperXCapture(
  store: Store,
  endpoint: string,
  bearer: string,
  voiceLang: string,
): Promise<void> {
  if (activeSession) stopWhisperXCapture();

  store.dispatch({ type: 'VOICE_START' });

  if (!endpoint) {
    store.dispatch({ type: 'VOICE_ERROR', error: 'whisperX endpoint missing' });
    return;
  }
  try {
    new URL(endpoint);
  } catch {
    store.dispatch({ type: 'VOICE_ERROR', error: 'whisperX endpoint URL is invalid' });
    return;
  }
  if (typeof navigator === 'undefined' || !navigator.mediaDevices?.getUserMedia) {
    store.dispatch({ type: 'VOICE_ERROR', error: 'Microphone not available in this browser' });
    return;
  }

  let stream: MediaStream;
  try {
    stream = await navigator.mediaDevices.getUserMedia({ audio: true });
  } catch (err) {
    store.dispatch({
      type: 'VOICE_ERROR',
      error: err instanceof Error ? err.message : 'Microphone permission denied',
    });
    return;
  }

  const mime = pickMimeType();
  const recorder = mime
    ? new MediaRecorder(stream, { mimeType: mime })
    : new MediaRecorder(stream);

  const session: WhisperXSession = {
    recorder,
    stream,
    chunks: [],
    abort: new AbortController(),
    store,
    endpoint: endpoint.replace(/\/+$/, ''),
    bearer: bearer.trim(),
    language: bcp47ToWhisper(voiceLang),
    cancelled: false,
    pollTimer: null,
  };
  activeSession = session;

  recorder.ondataavailable = (e: BlobEvent) => {
    if (e.data && e.data.size > 0) session.chunks.push(e.data);
  };

  recorder.onstop = () => {
    for (const track of session.stream.getTracks()) track.stop();
    if (session.cancelled || session.chunks.length === 0) {
      if (activeSession === session) activeSession = null;
      return;
    }
    const blob = new Blob(session.chunks, { type: recorder.mimeType || 'audio/webm' });
    void transcribeAndDispatch(session, blob);
  };

  recorder.onerror = (event: Event) => {
    const err = (event as unknown as { error?: { message?: string } }).error;
    session.store.dispatch({
      type: 'VOICE_ERROR',
      error: err?.message || 'MediaRecorder error',
    });
    stopWhisperXCapture();
  };

  recorder.start();
}

export function stopWhisperXCapture(cancel = false): void {
  const session = activeSession;
  if (!session) return;
  if (cancel) {
    session.cancelled = true;
    session.abort.abort();
    if (session.pollTimer) clearTimeout(session.pollTimer);
    activeSession = null;
  }
  if (session.recorder.state !== 'inactive') {
    try { session.recorder.stop(); } catch { /* ignore */ }
  } else {
    for (const track of session.stream.getTracks()) track.stop();
  }
}

export function isWhisperXActive(): boolean {
  return activeSession !== null;
}
