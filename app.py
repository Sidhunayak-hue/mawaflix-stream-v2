<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>TM MAWA FLIX - {escape(original_name)}</title>
    <style>
        :root {{
            --bg: #07070a;
            --surface: #111116;
            --surface-2: #181820;
            --border: #262632;
            --text: #f5f5f7;
            --muted: #9c9ca8;
            --gold: #eab308;
            --gold-bright: #facc15;
            --gold-ink: #09090b;
        }}
        * {{ margin: 0; padding: 0; box-sizing: border-box; }}
        body {{
            background: radial-gradient(circle at top, #17140b 0%, var(--bg) 42%);
            color: var(--text);
            font-family: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
            min-height: 100vh;
        }}
        .topbar {{
            position: sticky;
            top: 0;
            z-index: 10;
            height: 64px;
            padding: 0 20px;
            display: flex;
            align-items: center;
            justify-content: space-between;
            background: rgba(7, 7, 10, 0.88);
            backdrop-filter: blur(10px);
            border-bottom: 1px solid var(--border);
        }}
        .brand {{
            font-size: 20px;
            font-weight: 900;
            letter-spacing: 0.06em;
            color: var(--text);
        }}
        .brand span {{ color: var(--gold-bright); }}
        .badge {{
            font-size: 11px;
            font-weight: 700;
            letter-spacing: 0.05em;
            color: var(--gold-bright);
            background: rgba(234, 179, 8, 0.12);
            border: 1px solid rgba(234, 179, 8, 0.35);
            padding: 5px 10px;
            border-radius: 999px;
        }}
        .container {{
            width: 100%;
            max-width: 1120px;
            margin: 0 auto;
            padding: 16px;
        }}
        .player-wrap {{
            background: #000;
            border: 1px solid var(--border);
            border-radius: 14px;
            overflow: hidden;
            box-shadow: 0 20px 50px rgba(0, 0, 0, 0.65);
        }}
        video {{
            display: block;
            width: 100%;
            aspect-ratio: 16 / 9;
            max-height: 74vh;
            background: #000;
            object-fit: contain;
            transition: aspect-ratio 0.15s ease, object-fit 0.15s ease;
        }}
        video.ratio-fill {{
            aspect-ratio: 16 / 9;
            object-fit: cover;
        }}
        video.ratio-21-9 {{
            aspect-ratio: 21 / 9;
            object-fit: cover;
        }}
        video.ratio-4-3 {{
            aspect-ratio: 4 / 3;
            object-fit: contain;
        }}
        .meta-card {{
            margin-top: 16px;
            padding: 18px;
            background: var(--surface);
            border: 1px solid var(--border);
            border-radius: 14px;
        }}
        .meta-top {{
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 8px;
            margin-bottom: 10px;
        }}
        .pill {{
            font-size: 12px;
            font-weight: 700;
            padding: 4px 10px;
            border-radius: 6px;
            background: var(--surface-2);
            color: var(--gold-bright);
            border: 1px solid var(--border);
        }}
        .filename {{
            font-size: 16px;
            font-weight: 700;
            line-height: 1.4;
            word-break: break-word;
        }}
        .subtext {{
            margin-top: 6px;
            font-size: 13px;
            color: var(--muted);
            line-height: 1.5;
        }}
        .mkv-note {{
            margin-top: 12px;
            padding: 10px 12px;
            border-radius: 10px;
            font-size: 13px;
            line-height: 1.5;
            color: var(--gold-bright);
            background: rgba(234, 179, 8, 0.09);
            border: 1px solid rgba(234, 179, 8, 0.28);
        }}
        .controls-grid {{
            display: grid;
            grid-template-columns: 1fr;
            gap: 10px;
            margin-top: 14px;
            padding-top: 14px;
            border-top: 1px solid var(--border);
        }}
        .control-box {{
            display: flex;
            flex-direction: column;
            gap: 6px;
            background: var(--surface-2);
            border: 1px solid var(--border);
            border-radius: 10px;
            padding: 10px 12px;
        }}
        .control-label {{
            font-size: 11px;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            color: var(--muted);
        }}
        select.ctrl-select {{
            width: 100%;
            padding: 8px 10px;
            border-radius: 8px;
            border: 1px solid var(--border);
            background: var(--bg);
            color: var(--text);
            font-size: 13px;
            font-weight: 600;
            outline: none;
        }}
        select.ctrl-select:focus {{ border-color: var(--gold); }}
        .actions {{
            display: grid;
            grid-template-columns: 1fr;
            gap: 10px;
            margin-top: 16px;
        }}
        .btn {{
            display: flex;
            align-items: center;
            justify-content: center;
            gap: 8px;
            padding: 12px 16px;
            border-radius: 10px;
            font-size: 14px;
            font-weight: 700;
            text-decoration: none;
            cursor: pointer;
            border: 1px solid var(--border);
            background: var(--surface-2);
            color: var(--text);
            transition: transform 0.12s ease, border-color 0.15s ease, background 0.15s ease;
        }}
        .btn:hover {{ border-color: var(--gold); }}
        .btn.primary {{
            background: var(--gold);
            color: var(--gold-ink);
            border-color: var(--gold-bright);
        }}
        .btn.primary:hover {{ background: var(--gold-bright); }}
        .status-bar {{
            margin-top: 14px;
            font-size: 13px;
            font-weight: 600;
            color: var(--gold-bright);
        }}
        footer {{
            text-align: center;
            color: var(--muted);
            font-size: 12px;
            padding: 28px 16px 36px;
        }}
        @media (min-width: 640px) {{
            .container {{ padding: 24px 20px; }}
            .controls-grid {{ grid-template-columns: repeat(3, 1fr); }}
            .actions {{ grid-template-columns: repeat(4, 1fr); }}
        }}
    </style>
</head>
<body>
    <header class="topbar">
        <div class="brand">TM MAWA <span>FLIX</span></div>
        <span class="badge">HIGH-SPEED CLOUD STREAM</span>
    </header>
    <main class="container">
        <section class="player-wrap">
            <video id="video-player" controls playsinline preload="metadata">
                <source src="/stream/{quote(unique_id)}" type="{escape(source_mime)}">
                Your browser does not support HTML5 video.
            </video>
        </section>
        <section class="meta-card">
            <div class="meta-top">
                <span class="pill">{size_gb}</span>
                <span class="pill">{escape(source_mime)}</span>
            </div>
            <h1 class="filename">{escape(original_name)}</h1>
            <p class="subtext">Direct zero-disk stream from Telegram. Use VLC or MX Player for multi-audio/subtitle MKV files.</p>
            {mkv_banner}

            <div class="controls-grid">
                <div class="control-box">
                    <label class="control-label" for="aspect-select">Aspect Ratio</label>
                    <select id="aspect-select" class="ctrl-select">
                        <option value="default" selected>Default (16:9 Fit)</option>
                        <option value="fill">Fill Frame (Crop)</option>
                        <option value="21-9">Ultrawide (21:9)</option>
                        <option value="4-3">Classic (4:3)</option>
                    </select>
                </div>

                <div class="control-box">
                    <label class="control-label" for="audio-select">Audio Language</label>
                    <select id="audio-select" class="ctrl-select">
                        <option value="">Default Track</option>
                    </select>
                </div>

                <div class="control-box">
                    <label class="control-label" for="subtitle-select">Subtitles</label>
                    <select id="subtitle-select" class="ctrl-select">
                        <option value="off">Off</option>
                    </select>
                </div>
            </div>

            <div class="actions">
                <a class="btn primary" href="{escape(download_url)}">Download File</a>
                <a class="btn" href="{escape(vlc_url)}">Open in VLC</a>
                <a class="btn" href="{escape(mx_intent_url)}">Open in MX Player</a>
                <button type="button" class="btn" id="copy-link-btn">Copy Watch Link</button>
            </div>
            <p class="status-bar" id="player-status">Ready for playback</p>
        </section>
    </main>
    <footer>TM MAWA FLIX STREAM</footer>
    <script>
        const video = document.getElementById("video-player");
        const status = document.getElementById("player-status");
        const copyBtn = document.getElementById("copy-link-btn");
        const aspectSelect = document.getElementById("aspect-select");
        const audioSelect = document.getElementById("audio-select");
        const subtitleSelect = document.getElementById("subtitle-select");

        aspectSelect.addEventListener("change", () => {{
            video.classList.remove("ratio-fill", "ratio-21-9", "ratio-4-3");
            if (aspectSelect.value !== "default") {{
                video.classList.add(`ratio-${{aspectSelect.value}}`);
            }}
            status.textContent = `Aspect ratio: ${{aspectSelect.options[aspectSelect.selectedIndex].text}}`;
        }});

        function syncTracks() {{
            if (video.audioTracks && video.audioTracks.length > 0) {{
                audioSelect.innerHTML = "";
                for (let i = 0; i < video.audioTracks.length; i++) {{
                    const tr = video.audioTracks[i];
                    const opt = document.createElement("option");
                    opt.value = String(i);
                    opt.textContent = tr.label || tr.language || `Audio Track ${{i + 1}}`;
                    if (tr.enabled) opt.selected = true;
                    audioSelect.appendChild(opt);
                }}
            }} else {{
                audioSelect.innerHTML = '<option value="">Default (Use VLC/MX for MKV audio)</option>';
            }}

            subtitleSelect.innerHTML = '<option value="off">Off</option>';
            if (video.textTracks && video.textTracks.length > 0) {{
                for (let i = 0; i < video.textTracks.length; i++) {{
                    const tr = video.textTracks[i];
                    if (tr.kind === "subtitles" || tr.kind === "captions") {{
                        const opt = document.createElement("option");
                        opt.value = String(i);
                        opt.textContent = tr.label || tr.language || `Subtitle ${{i + 1}}`;
                        if (tr.mode === "showing") opt.selected = true;
                        subtitleSelect.appendChild(opt);
                    }}
                }}
            }}
        }}

        audioSelect.addEventListener("change", () => {{
            if (!video.audioTracks || audioSelect.value === "") return;
            const targetIdx = Number(audioSelect.value);
            for (let i = 0; i < video.audioTracks.length; i++) {{
                video.audioTracks[i].enabled = (i === targetIdx);
            }}
            status.textContent = `Audio switched to: ${{audioSelect.options[audioSelect.selectedIndex].text}}`;
        }});

        subtitleSelect.addEventListener("change", () => {{
            if (!video.textTracks) return;
            for (let i = 0; i < video.textTracks.length; i++) {{
                video.textTracks[i].mode = "disabled";
            }}
            if (subtitleSelect.value !== "off") {{
                const idx = Number(subtitleSelect.value);
                if (video.textTracks[idx]) {{
                    video.textTracks[idx].mode = "showing";
                }}
            }}
            status.textContent = `Subtitles: ${{subtitleSelect.options[subtitleSelect.selectedIndex].text}}`;
        }});

        video.addEventListener("loadedmetadata", syncTracks);
        video.addEventListener("waiting", () => {{ status.textContent = "Buffering stream..."; }});
        video.addEventListener("playing", () => {{ status.textContent = "Playing stream"; }});
        video.addEventListener("error", () => {{
            status.textContent = "Browser playback unsupported for this codec. Use VLC, MX Player, or Download.";
        }});

        copyBtn.addEventListener("click", async () => {{
            try {{
                await navigator.clipboard.writeText(window.location.href);
                copyBtn.textContent = "Link Copied";
                setTimeout(() => {{ copyBtn.textContent = "Copy Watch Link"; }}, 1800);
            }} catch (_) {{
                status.textContent = "Copy URL from browser address bar.";
            }}
        }});
    </script>
</body>
</html>
