# sysdash

Zero-build web dashboard for this machine (CPU, memory, disks, network,
processes, services, GPU via `nvidia-smi`, temperatures, PSI). Python stdlib
+ `psutil` backend, single vanilla-JS page — no Node, no CDN, works offline.

## Run

    python3 ~/sysdash/server.py                 # 0.0.0.0:8090
    python3 ~/sysdash/server.py --port 9000 --host 127.0.0.1 --interval 1.0

Stop: `Ctrl-C` (or `pkill -f sysdash/server.py`).

## Access & auth

- From the machine itself: `http://127.0.0.1:8090/` — no token needed.
- From the LAN: `http://<this-ip>:8090/` — the page prompts once for the
  token stored in `token.txt` (kept in browser localStorage afterwards).
  Requests from anything but loopback must send it (`X-Auth` header or
  `?token=`); otherwise the API returns 401.

## Notes

- History is a 10-minute ring buffer in server memory (default 2 s interval) —
  charts survive page refreshes; they reset when the server restarts.
- GPU/services probes are cached subprocess calls; if a source is unavailable
  its card hides itself instead of breaking the page.
- Data sources: `psutil`, `/proc/pressure`, `/sys/class/thermal`,
  `nvidia-smi`, `systemctl`.

## Start on boot (optional, user-level systemd)

    mkdir -p ~/.config/systemd/user
    cat > ~/.config/systemd/user/sysdash.service <<'EOF'
    [Unit]
    Description=sysdash system monitor
    [Service]
    ExecStart=/usr/bin/python3 %h/sysdash/server.py
    Restart=on-failure
    [Install]
    WantedBy=default.target
    EOF
    systemctl --user daemon-reload && systemctl --user enable --now sysdash
    loginctl enable-linger $USER     # keep it running without a login session
