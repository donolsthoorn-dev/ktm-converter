#!/usr/bin/env python3
"""
Haal bestanden van remote FTP/SFTP binnen naar de lokale input-map.

Ondersteunde protocollen:
  - sftp
  - ftps (FTP over TLS, explicit)
  - ftp  (onversleuteld)

Configuratie via omgeving (zie .env.example):
  KTM_TRANSFER_PROTOCOL=ftps|sftp|ftp
  KTM_SFTP_HOST, KTM_SFTP_USER, KTM_SFTP_PASSWORD
Optioneel:
  KTM_SFTP_PORT (default: 21 voor ftp/ftps, 22 voor sftp)
  KTM_SFTP_REMOTE_DIR (/), KTM_SFTP_LOCAL_DIR (input)
  KTM_SFTP_FILES (komma- of regelgescheiden bestandsnamen)
  KTM_SFTP_PATTERN (glob, alleen als KTM_SFTP_FILES leeg is)
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import os
import socket
import stat
import sys
import time
from ftplib import FTP, FTP_TLS, error_perm
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from modules.env_loader import load_dotenv  # noqa: E402

load_dotenv()

import config  # noqa: E402


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _env_bool(name: str, default: bool = False) -> bool:
    raw = (os.environ.get(name) or "").strip().lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


def _env_int(name: str, default: int) -> int:
    raw = _env(name)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        print(
            f"Ongeldige integer voor {name}={raw!r}; fallback naar {default}.",
            file=sys.stderr,
        )
        return default


def _protocol() -> str:
    p = _env("KTM_TRANSFER_PROTOCOL", "sftp").lower()
    if p not in ("sftp", "ftps", "ftp"):
        print("KTM_TRANSFER_PROTOCOL moet sftp, ftps of ftp zijn.", file=sys.stderr)
        raise SystemExit(2)
    return p


def _connect_sftp():
    try:
        import paramiko
    except ImportError as e:
        print(
            "paramiko ontbreekt voor SFTP. Installeer met: pip install -r requirements.txt",
            file=sys.stderr,
        )
        raise SystemExit(1) from e

    host = _env("KTM_SFTP_HOST")
    user = _env("KTM_SFTP_USER")
    if not host or not user:
        print(
            "Zet KTM_SFTP_HOST en KTM_SFTP_USER in .env (zie .env.example).",
            file=sys.stderr,
        )
        raise SystemExit(2)

    port = _env_int("KTM_SFTP_PORT", 22)
    password = _env("KTM_SFTP_PASSWORD")
    key_path = _env("KTM_SFTP_KEY_PATH")

    pkey = None
    if key_path:
        key_file = Path(key_path).expanduser()
        if not key_file.is_file():
            print(f"Key-bestand niet gevonden: {key_file}", file=sys.stderr)
            raise SystemExit(2)
        # Probeer gangbare key-typen
        key_pass = _env("KTM_SFTP_KEY_PASSPHRASE") or None
        for loader in (
            paramiko.Ed25519Key,
            paramiko.RSAKey,
            paramiko.ECDSAKey,
        ):
            try:
                pkey = loader.from_private_key_file(str(key_file), password=key_pass)
                break
            except paramiko.SSHException:
                continue
        if pkey is None:
            print("Kon private key niet laden (formaat?).", file=sys.stderr)
            raise SystemExit(2)
    elif not password:
        print(
            "Zet KTM_SFTP_PASSWORD of KTM_SFTP_KEY_PATH in .env.",
            file=sys.stderr,
        )
        raise SystemExit(2)

    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    # Lange PIM-zips (meerdere GB): ruimere banner/auth timeouts.
    timeout_sec = float(_env("KTM_FTP_TIMEOUT_SEC", "120") or "120")
    client.connect(
        hostname=host,
        port=port,
        username=user,
        password=password or None,
        pkey=pkey,
        allow_agent=False,
        look_for_keys=False,
        timeout=timeout_sec,
        banner_timeout=timeout_sec,
        auth_timeout=timeout_sec,
    )
    transport = client.get_transport()
    if transport is not None:
        # Houd idle SSH-sessie levend tijdens grote downloads.
        transport.set_keepalive(30)
    return client, client.open_sftp()


def _close_sftp_quietly(client, sftp) -> None:
    try:
        sftp.close()
    except Exception:
        pass
    try:
        client.close()
    except Exception:
        pass


def _download_sftp_file_with_resume(
    client,
    sftp,
    rpath: str,
    dest: Path,
    expected_size: int = 0,
):
    """Download via SFTP met resume + reconnect (grote PIM-zips vallen anders af).

    Gebruikt geen prefetch-threads: die crashen hard bij connection drop.
    Returns (client, sftp) — mogelijk opnieuw verbonden na retries.
    """
    import paramiko

    retries = int(_env("KTM_FTP_RETRIES", "8") or "8")
    sleep_sec = float(_env("KTM_FTP_RETRY_SLEEP_SEC", "5") or "5")
    blocksize = int(_env("KTM_FTP_BLOCKSIZE", "1048576") or "1048576")
    attempt = 0
    while True:
        attempt += 1
        # Alleen echte partials hervatten; complete/corrupte locals opnieuw.
        offset = dest.stat().st_size if dest.exists() else 0
        if expected_size > 0 and 0 < offset < expected_size:
            pass
        else:
            if dest.exists():
                dest.unlink(missing_ok=True)
            offset = 0
        mode = "ab" if offset > 0 else "wb"
        try:
            with sftp.open(rpath, "rb") as rf:
                if offset > 0:
                    rf.seek(offset)
                with open(dest, mode) as lf:
                    while True:
                        chunk = rf.read(blocksize)
                        if not chunk:
                            break
                        lf.write(chunk)
            final = dest.stat().st_size if dest.exists() else 0
            if expected_size > 0 and final != expected_size:
                raise OSError(
                    f"Incomplete download: {final}/{expected_size} bytes for {rpath}"
                )
            return client, sftp
        except (paramiko.SSHException, EOFError, OSError, socket.timeout, TimeoutError) as e:
            if attempt > retries:
                raise RuntimeError(
                    f"Download SFTP-fout na {retries} retries: {rpath}: {e}"
                ) from e
            print(
                f"Waarschuwing: SFTP-download onderbroken voor {rpath} "
                f"(attempt {attempt}/{retries}, resume vanaf {offset} bytes): {e}",
                file=sys.stderr,
            )
            time.sleep(sleep_sec)
            _close_sftp_quietly(client, sftp)
            client, sftp = _connect_sftp()


def _connect_ftp(use_tls: bool):
    host = _env("KTM_SFTP_HOST")
    user = _env("KTM_SFTP_USER")
    password = _env("KTM_SFTP_PASSWORD")
    if not host or not user or not password:
        print(
            "Zet KTM_SFTP_HOST, KTM_SFTP_USER en KTM_SFTP_PASSWORD in .env.",
            file=sys.stderr,
        )
        raise SystemExit(2)

    port = _env_int("KTM_SFTP_PORT", 21)
    ftp = FTP_TLS() if use_tls else FTP()
    timeout_sec = float(_env("KTM_FTP_TIMEOUT_SEC", "120") or "120")
    ftp.connect(host=host, port=port, timeout=timeout_sec)
    ftp.login(user=user, passwd=password)
    if use_tls:
        # Beveilig datakanaal (zoals FileZilla: FTP over TLS)
        ftp.prot_p()
    return ftp


def _close_ftp_quietly(ftp) -> None:
    try:
        ftp.quit()
    except Exception:
        try:
            ftp.close()
        except Exception:
            pass


def _download_ftp_file_with_resume(
    ftp,
    remote_dir: str,
    name: str,
    dest: Path,
    use_tls: bool,
) -> None:
    retries = int(_env("KTM_FTP_RETRIES", "6") or "6")
    sleep_sec = float(_env("KTM_FTP_RETRY_SLEEP_SEC", "3") or "3")
    blocksize = int(_env("KTM_FTP_BLOCKSIZE", "1048576") or "1048576")
    attempt = 0
    while True:
        attempt += 1
        offset = dest.stat().st_size if dest.exists() else 0
        mode = "ab" if offset > 0 else "wb"
        try:
            with open(dest, mode) as f:

                def _write(chunk: bytes) -> None:
                    f.write(chunk)

                ftp.retrbinary(
                    f"RETR {name}", _write, blocksize=blocksize, rest=offset if offset > 0 else None
                )
            return
        except error_perm as e:
            # 550 = bestand (nog) niet gevonden — vaak tijdelijk tijdens FTP-drop.
            if attempt > retries:
                raise RuntimeError(
                    f"Download FTP-fout na {retries} retries: {name}: {e}"
                ) from e
            if dest.exists():
                dest.unlink(missing_ok=True)
            wait = max(sleep_sec, 15.0)
            print(
                f"Waarschuwing: FTP {e} voor {name} "
                f"(attempt {attempt}/{retries}); opnieuw over {wait:.0f}s.",
                file=sys.stderr,
            )
            time.sleep(wait)
            _close_ftp_quietly(ftp)
            ftp = _connect_ftp(use_tls=use_tls)
            ftp.cwd(remote_dir)
        except (TimeoutError, socket.timeout, OSError) as e:
            if attempt > retries:
                raise RuntimeError(f"Download gaf timeout/fout na {retries} retries: {name}") from e
            print(
                f"Waarschuwing: download onderbroken voor {name} "
                f"(attempt {attempt}/{retries}, resume vanaf {offset} bytes).",
                file=sys.stderr,
            )
            time.sleep(sleep_sec)
            _close_ftp_quietly(ftp)
            ftp = _connect_ftp(use_tls=use_tls)
            ftp.cwd(remote_dir)


def _norm_remote(path: str) -> str:
    p = path.replace("\\", "/").strip()
    if not p.startswith("/"):
        p = "/" + p
    return p.rstrip("/") or "/"


def _join_remote(remote_dir: str, name: str) -> str:
    base = remote_dir.rstrip("/") or "/"
    if base == "/":
        return "/" + name
    return base + "/" + name


def _display_remote_file(remote_dir: str, name: str) -> str:
    return _join_remote(remote_dir, name)


def _skip_if_exists(dest: Path) -> bool:
    # CSV is leidend: default is overschrijven van bestaande lokale bestanden.
    # Optioneel oud gedrag via KTM_SFTP_SKIP_EXISTING=1.
    if not _env_bool("KTM_SFTP_SKIP_EXISTING", False):
        return False
    if dest.exists():
        print(f"Overslaan (bestaat al): {dest}")
        return True
    return False


def _ftp_mdtm(ftp, name: str) -> str | None:
    try:
        resp = ftp.sendcmd(f"MDTM {name}")
        # "213 YYYYMMDDHHMMSS"
        parts = (resp or "").strip().split()
        if len(parts) >= 2 and parts[0] == "213":
            return parts[1]
    except Exception:
        return None
    return None


def collect_remote_fingerprints(names: list[str], remote_dir: str | None = None) -> dict[str, Any]:
    """
    Remote size (+ mtime indien beschikbaar) zonder download.
    Return: {filename: {"size": int, "mtime": str|None}, ...}
    """
    wanted = [n.strip() for n in names if n and n.strip()]
    if not wanted:
        return {}
    protocol = _protocol()
    rd = _norm_remote(remote_dir or _env("KTM_SFTP_REMOTE_DIR", "/"))
    out: dict[str, Any] = {}

    if protocol == "sftp":
        client, sftp = _connect_sftp()
        try:
            for name in wanted:
                rpath = _join_remote(rd, name)
                try:
                    st = sftp.stat(rpath)
                except OSError:
                    out[name] = {"size": None, "mtime": None, "missing": True}
                    continue
                out[name] = {
                    "size": int(getattr(st, "st_size", 0) or 0),
                    "mtime": int(getattr(st, "st_mtime", 0) or 0) or None,
                    "missing": False,
                }
        finally:
            sftp.close()
            client.close()
        return out

    use_tls = protocol == "ftps"
    ftp = _connect_ftp(use_tls=use_tls)
    try:
        ftp.cwd(rd)
        for name in wanted:
            size: int | None
            try:
                size_val = ftp.size(name)
                size = int(size_val) if size_val is not None else None
            except Exception:
                size = None
            mtime = _ftp_mdtm(ftp, name)
            missing = size is None and mtime is None
            # Probeer bestaan via nlst fallback
            if missing:
                try:
                    names = {n.split("/")[-1] for n in ftp.nlst() if n not in (".", "..")}
                    missing = name not in names
                except Exception:
                    missing = True
            out[name] = {"size": size, "mtime": mtime, "missing": missing}
    finally:
        _close_ftp_quietly(ftp)
    return out


def _list_remote_sftp(sftp, remote_dir: str) -> None:
    rd = _norm_remote(remote_dir)
    print(f"Inhoud van {rd}:")
    for attr in sorted(sftp.listdir_attr(rd), key=lambda a: a.filename):
        mode = "d" if stat.S_ISDIR(attr.st_mode) else "-"
        size = attr.st_size if not stat.S_ISDIR(attr.st_mode) else 0
        print(f"  {mode} {attr.filename:50} {size:>12}")


def _parse_file_list(raw: str | None) -> list[str]:
    if not raw:
        return []
    out: list[str] = []
    for chunk in raw.replace("\n", ",").split(","):
        s = chunk.strip()
        if s:
            out.append(s)
    return out


def _should_take(name: str, pattern: str | None) -> bool:
    if not pattern:
        return True
    return fnmatch.fnmatch(name, pattern)


def _download_tree_sftp(
    client,
    sftp,
    remote_dir: str,
    local_dir: Path,
    pattern: str | None,
    recursive: bool,
    dry_run: bool,
) -> tuple[int, int, Any, Any]:
    """Returns (files_copied, bytes_total, client, sftp)."""
    rd = _norm_remote(remote_dir)
    local_dir.mkdir(parents=True, exist_ok=True)
    n_files = 0
    n_bytes = 0
    for attr in sftp.listdir_attr(rd):
        name = attr.filename
        if name in (".", ".."):
            continue
        rpath = _join_remote(rd, name)
        if stat.S_ISDIR(attr.st_mode):
            if recursive:
                sub_n, sub_b, client, sftp = _download_tree_sftp(
                    client,
                    sftp,
                    rpath,
                    local_dir / name,
                    pattern,
                    recursive,
                    dry_run,
                )
                n_files += sub_n
                n_bytes += sub_b
            continue
        if not _should_take(name, pattern):
            continue
        dest = local_dir / name
        if _skip_if_exists(dest):
            continue
        size = int(getattr(attr, "st_size", 0) or 0)
        if dry_run:
            print(f"[dry-run] zou ophalen: {rpath} -> {dest} ({size} bytes)")
        else:
            print(f"Ophalen: {rpath} -> {dest}")
            client, sftp = _download_sftp_file_with_resume(
                client, sftp, rpath, dest, expected_size=size
            )
            n_bytes += size
        n_files += 1
    return n_files, n_bytes, client, sftp


def _download_named_sftp(
    client,
    sftp,
    remote_dir: str,
    local_dir: Path,
    names: list[str],
    dry_run: bool,
) -> tuple[int, int, Any, Any]:
    """Download exacte bestandsnamen onder remote_dir (geen wildcards)."""
    rd = _norm_remote(remote_dir)
    local_dir.mkdir(parents=True, exist_ok=True)
    n_files = 0
    n_bytes = 0
    for name in names:
        rpath = _join_remote(rd, name)
        dest = local_dir / name
        if _skip_if_exists(dest):
            continue
        try:
            st = sftp.stat(rpath)
        except OSError as e:
            print(f"Niet gevonden op server: {rpath} ({e})", file=sys.stderr)
            continue
        if stat.S_ISDIR(st.st_mode):
            print(f"Overslaan (is een map): {rpath}", file=sys.stderr)
            continue
        size = int(getattr(st, "st_size", 0) or 0)
        if dry_run:
            print(f"[dry-run] zou ophalen: {rpath} -> {dest} ({size} bytes)")
        else:
            print(f"Ophalen: {rpath} -> {dest}")
            client, sftp = _download_sftp_file_with_resume(
                client, sftp, rpath, dest, expected_size=size
            )
            n_bytes += size
        n_files += 1
    return n_files, n_bytes, client, sftp


def main() -> int:
    ap = argparse.ArgumentParser(description="FTP/SFTP: bestanden naar lokale input-map.")
    ap.add_argument(
        "--remote",
        default=_env("KTM_SFTP_REMOTE_DIR", "/"),
        help="Remote map (default: KTM_SFTP_REMOTE_DIR of /).",
    )
    ap.add_argument(
        "--local",
        default=_env("KTM_SFTP_LOCAL_DIR") or config.INPUT_DIR,
        help=f"Lokale map (default: KTM_SFTP_LOCAL_DIR of {config.INPUT_DIR}).",
    )
    ap.add_argument(
        "--pattern",
        default=_env("KTM_SFTP_PATTERN") or None,
        help='Alleen bestandsnamen die hierop matchen (bijv. "*.xml").',
    )
    ap.add_argument(
        "--recursive",
        action="store_true",
        help="Ook submappen downloaden (behoudt structuur onder --local).",
    )
    ap.add_argument(
        "--list",
        action="store_true",
        help="Alleen remote map tonen, niets downloaden.",
    )
    ap.add_argument(
        "--dry-run",
        action="store_true",
        help="Toon wat zou worden opgehaald zonder te schrijven.",
    )
    ap.add_argument(
        "--files",
        default=None,
        metavar="NAMEN",
        help="Komma-gescheiden bestandsnamen (alleen deze). Overschrijft KTM_SFTP_FILES.",
    )
    ap.add_argument(
        "--fingerprint",
        action="store_true",
        help="Alleen remote size/mtime JSON voor --files (geen download).",
    )
    args = ap.parse_args()

    file_list = _parse_file_list(args.files) or _parse_file_list(_env("KTM_SFTP_FILES"))

    if args.fingerprint:
        if not file_list:
            print("--fingerprint vereist --files", file=sys.stderr)
            return 2
        fp = collect_remote_fingerprints(file_list, remote_dir=args.remote)
        print(json.dumps(fp, indent=2, sort_keys=True))
        return 0

    protocol = _protocol()
    remote_dir = _norm_remote(args.remote)
    local_dir = Path(args.local)
    local_dir.mkdir(parents=True, exist_ok=True)

    if protocol == "sftp":
        client, sftp = _connect_sftp()
        try:
            if args.list:
                _list_remote_sftp(sftp, remote_dir)
                return 0
            if file_list:
                n_files, n_bytes, client, sftp = _download_named_sftp(
                    client, sftp, remote_dir, local_dir, file_list, args.dry_run
                )
            else:
                n_files, n_bytes, client, sftp = _download_tree_sftp(
                    client,
                    sftp,
                    remote_dir,
                    local_dir,
                    args.pattern,
                    args.recursive,
                    args.dry_run,
                )
        finally:
            _close_sftp_quietly(client, sftp)
    else:
        use_tls = protocol == "ftps"
        ftp = _connect_ftp(use_tls=use_tls)
        try:
            ftp.cwd(remote_dir)
            if args.list:
                print(f"Inhoud van {remote_dir}:")
                names = sorted(ftp.nlst())
                for name in names:
                    if name in (".", ".."):
                        continue
                    base = name.split("/")[-1]
                    size = 0
                    try:
                        size_val = ftp.size(base)
                        size = int(size_val) if size_val is not None else 0
                    except Exception:
                        pass
                    print(f"  - {base:50} {size:>12}")
                return 0
            if args.recursive:
                print(
                    "--recursive wordt op FTP/FTPS nu niet ondersteund.",
                    file=sys.stderr,
                )
                return 2
            names = sorted([n.split("/")[-1] for n in ftp.nlst() if n not in (".", "..")])
            if file_list:
                wanted = file_list
            else:
                wanted = [n for n in names if _should_take(n, args.pattern)]
            n_files = 0
            n_bytes = 0
            for name in wanted:
                if name not in names:
                    print(
                        f"Niet gevonden op server: {_display_remote_file(remote_dir, name)}",
                        file=sys.stderr,
                    )
                    continue
                dest = local_dir / name
                if _skip_if_exists(dest):
                    continue
                size = 0
                try:
                    size_val = ftp.size(name)
                    size = int(size_val) if size_val is not None else 0
                except Exception:
                    pass
                if args.dry_run:
                    print(
                        f"[dry-run] zou ophalen: {_display_remote_file(remote_dir, name)} -> {dest} ({size} bytes)"
                    )
                else:
                    print(f"Ophalen: {_display_remote_file(remote_dir, name)} -> {dest}")
                    _download_ftp_file_with_resume(
                        ftp,
                        remote_dir=remote_dir,
                        name=name,
                        dest=dest,
                        use_tls=use_tls,
                    )
                    n_bytes += size
                n_files += 1
        finally:
            _close_ftp_quietly(ftp)

    if args.dry_run:
        print(f"[dry-run] {n_files} bestand(en).")
    else:
        print(f"Klaar: {n_files} bestand(en), {n_bytes} bytes.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
