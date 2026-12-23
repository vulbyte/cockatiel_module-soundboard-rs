# Cockatiel Soundboard

Viewers spend points to play a sound effect on the streamer's machine — the
audio twin of the `fake-input` module.

Commands:
- `!soundboard <sound>` — play a sound. `<sound>` can be `page/name`, or a bare
  `name` when that name is unique across pages.
- `!soundboard list` — show every page with its enabled/disabled state and its
  sounds.
- `!soundboard enable <page>` / `!soundboard disable <page>` — toggle a page
  (moderator+ by default; see `page_toggle_role`).
- `!soundboard help` — usage.
- `!snd <sound>` — backwards-compatible alias for `!soundboard <sound>` (also
  accepts `list` / `help`).

## Pages and sound discovery

Drop audio files into the **sounds folder** and the module picks them all up
automatically (re-scanned every 5s, so a newly added file or page appears
without a restart).

- Root-level files belong to the `default` page:
  `sounds/airhorn.wav` -> page `default`, sound `airhorn`, triggered with
  `!soundboard airhorn` or `!soundboard default/airhorn`.
- Each direct subfolder is a page:
  `sounds/horror/airhorn.wav` -> page `horror`, sound `airhorn`, triggered with
  `!soundboard horror/airhorn` (or bare `!soundboard airhorn` if no other page
  has an `airhorn`).
- The file's stem is the sound name. Hidden files/folders (leading `.`) are
  ignored.
- If a bare name exists on multiple pages the reply lists the `page/name`
  candidates; use the page-qualified form.

Disabled pages reject their sounds with a chat reply naming the page. The
`default`/root page can be toggled too. Enabled state is global (not per page
price/volume — price, volume and cooldown stay module-wide).

## Configuration (`config.json`)

Under `module_specific`:

```json
{
  "price": 10000,
  "sounds_dir": "sounds",
  "volume": 0.3,
  "cooldown_secs": 0,
  "page_toggle_role": "mod",
  "data_dir": "~/.cockatiel/soundboard"
}
```

- **`sounds_dir`** — the folder to scan for audio files and page subfolders
  (relative to the module's working directory, or absolute).
- **`volume`** — the single playback volume `[0,1]` (default `0.3` — 30%, quiet
  first; the streamer can raise it). It is applied AFTER normalisation, so a
  quiet recording and a loud one both play at the same loudness.
- **`price`** — points a viewer spends per sound (deducted from their current
  score by the engine; the lifetime total is untouched).
- **`cooldown_secs`** — optional fixed pause (seconds) between plays. Default
  `0` = the next sound starts the moment the previous one finishes.
- **`page_toggle_role`** — minimum role allowed to run `enable`/`disable`:
  `"mod"` (default), `"admin"`, `"owner"`, `"sponsor"`, or `"user"`. Unknown
  values fail closed to `mod`. This gate is in-module role-based — not the
  manifest price.
- **`data_dir`** — folder for persistent module state (default
  `~/.cockatiel/soundboard`). `~` is expanded.

The command prefix is owned globally by the engine (`command_token`);
`command_flag` is no longer a module setting and old keys are ignored.

Missing `module_specific` keys are backfilled into `config.json` at startup
without touching existing values or unknown keys.

## Data files

- `<data_dir>/pages.json` — persistent page toggle state, written atomically
  (temp file + rename):
  ```json
  {
    "disabled_pages": ["horror"]
  }
  ```
  Missing/corrupt files are treated as all pages enabled.

## Normalisation

Every clip is decoded and its integrated loudness is measured with a
**K-weighted ITU-R BS.1770 meter (LUFS)**. Each sample is then scaled toward a
target of **-14 LUFS** (the common streaming loudness target), clamped to ±24 dB
so a near-silent clip can't be boosted into distortion, and finally the
configured `volume` is applied. The result: all sounds play at the same
loudness regardless of how loud or quiet the source file was recorded, and the
30% default keeps the first play conservative.

## Playback rule

Sounds play **serially**: only one at a time. Each viewer's next sound waits
until the current file has finished, then plays immediately.

## Gates

The engine enforces `price`, `authority`, and `min_rank` from
`cockatiel_module_info.json` before a message reaches the module, so the module
never deducts points itself. Ship defaults: `authority: 0` (anyone), `min_rank: 0`
(no rank gate), `price: 10000`. Page enable/disable is gated in-module by
`page_toggle_role`.

## Supported formats

wav / mp3 / flac / ogg / m4a / aac (via rodio + symphonia). No external player
required.
