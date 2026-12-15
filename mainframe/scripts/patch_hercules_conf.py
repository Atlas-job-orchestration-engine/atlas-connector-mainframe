#!/usr/bin/env python3
"""Patch Hercules configuration files and TK5 parm overrides for a cloned MVS-TK5 LPAR."""

from __future__ import annotations

import argparse
import re
import shutil
from pathlib import Path

DIRECTIVE_KEYS = (
    "CPUSERIAL",
    "CPUMODEL",
    "LPARNAME",
    "CNSLPORT",
    "HTTPPORT",
    "READER_000C",
)


def detect_s370_arch(cnf_files: list[Path]) -> bool:
    for p in cnf_files:
        for line in p.read_text(encoding="utf-8", errors="replace").splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#") or stripped.startswith("*"):
                continue
            if re.match(r"^ARCHLVL\s+S/370\b", stripped, re.IGNORECASE):
                return True
    return False


def patch_file(
    path: Path,
    *,
    lpar_name: str,
    lpar_num: str,
    cpu_serial: str,
    cpu_model: str,
    cnsl_port: int,
    reader_port: int,
    ebcdic_reader_port: int,
    herc_http_port: int,
    is_s370: bool,
    seen: dict[str, bool],
) -> list[str]:
    original = path.read_text(encoding="utf-8", errors="replace")
    lines = original.splitlines(keepends=True)
    changes: list[str] = []

    out_lines: list[str] = []
    for raw in lines:
        stripped = raw.strip()
        if not stripped or stripped.startswith("#") or stripped.startswith("*"):
            out_lines.append(raw)
            continue

        newline = "\r\n" if raw.endswith("\r\n") else ("\n" if raw.endswith("\n") else "")

        if re.match(r"^CPUSERIAL\b", stripped, re.IGNORECASE):
            out_lines.append(f"CPUSERIAL   {cpu_serial}{newline}")
            seen["CPUSERIAL"] = True
            changes.append(f"{path.name}: CPUSERIAL -> {cpu_serial}")
        elif re.match(r"^CPUMODEL\b", stripped, re.IGNORECASE):
            out_lines.append(f"CPUMODEL    {cpu_model}{newline}")
            seen["CPUMODEL"] = True
            changes.append(f"{path.name}: CPUMODEL -> {cpu_model}")
        elif re.match(r"^LPARNAME\b", stripped, re.IGNORECASE):
            out_lines.append(f"LPARNAME    {lpar_name}{newline}")
            seen["LPARNAME"] = True
            changes.append(f"{path.name}: LPARNAME -> {lpar_name}")
        elif re.match(r"^LPARNUM\b", stripped, re.IGNORECASE):
            if is_s370:
                # S/370 mode expects LPARNUM BASIC; drop numeric LPARNUM overrides
                changes.append(f"{path.name}: removed LPARNUM (S/370 mode uses BASIC)")
            else:
                out_lines.append(f"LPARNUM     {lpar_num}{newline}")
                changes.append(f"{path.name}: LPARNUM -> {lpar_num}")
        elif re.match(r"^CNSLPORT\b", stripped, re.IGNORECASE):
            out_lines.append(f"CNSLPORT    {cnsl_port}{newline}")
            seen["CNSLPORT"] = True
            changes.append(f"{path.name}: CNSLPORT -> {cnsl_port}")
        elif re.match(r"^HTTPPORT\b", stripped, re.IGNORECASE):
            out_lines.append(f"HTTPPORT    {herc_http_port} NOAUTH{newline}")
            seen["HTTPPORT"] = True
            changes.append(f"{path.name}: HTTPPORT -> {herc_http_port} NOAUTH")
        elif re.match(r"^HTTP\s+PORT\b", stripped, re.IGNORECASE):
            out_lines.append(f"HTTP PORT   {herc_http_port} NOAUTH{newline}")
            seen["HTTPPORT"] = True
            changes.append(f"{path.name}: HTTP PORT -> {herc_http_port} NOAUTH")
        elif re.match(r"^0*00C\s+3505\b", stripped, re.IGNORECASE):
            out_lines.append(f"000C        3505    127.0.0.1:{reader_port} sockdev ascii trunc eof{newline}")
            seen["READER_000C"] = True
            changes.append(f"{path.name}: 000C 3505 -> 127.0.0.1:{reader_port} sockdev")
        elif re.match(r"^0*10C\s+3505\b", stripped, re.IGNORECASE):
            out_lines.append(f"010C        3505    127.0.0.1:{ebcdic_reader_port} sockdev ebcdic trunc eof{newline}")
            changes.append(f"{path.name}: 010C 3505 -> 127.0.0.1:{ebcdic_reader_port} sockdev")
        elif re.match(r"^0*00E\s+1403\b", stripped, re.IGNORECASE):
            tokens = stripped.split()
            opts = " ".join(tokens[3:]) if len(tokens) > 3 else "noclear"
            out_lines.append(f"000E        1403    prt/prt00e.txt {opts}{newline}")
            changes.append(f"{path.name}: 000E 1403 -> prt/prt00e.txt {opts}")
        else:
            out_lines.append(raw)

    if changes:
        backup = path.with_suffix(path.suffix + ".bak")
        if not backup.exists():
            shutil.copy2(path, backup)
        path.write_text("".join(out_lines), encoding="utf-8")

    return changes


def append_missing_to_main(
    main_cnf: Path,
    *,
    lpar_name: str,
    cpu_serial: str,
    cpu_model: str,
    cnsl_port: int,
    reader_port: int,
    herc_http_port: int,
    is_s370: bool,
    seen: dict[str, bool],
) -> list[str]:
    additions: list[str] = []
    if not seen["CPUSERIAL"]:
        additions.append(f"CPUSERIAL   {cpu_serial}\n")
    if not seen["CPUMODEL"]:
        additions.append(f"CPUMODEL    {cpu_model}\n")
    if not seen["LPARNAME"] and not is_s370:
        additions.append(f"LPARNAME    {lpar_name}\n")
    if not seen["CNSLPORT"]:
        additions.append(f"CNSLPORT    {cnsl_port}\n")
    if not seen["HTTPPORT"]:
        additions.append(f"HTTP PORT   {herc_http_port} NOAUTH\n")
    if not seen["READER_000C"]:
        additions.append(f"000C        3505    127.0.0.1:{reader_port} sockdev ascii trunc eof\n")

    if not additions:
        return []

    backup = main_cnf.with_suffix(main_cnf.suffix + ".bak")
    if not backup.exists():
        shutil.copy2(main_cnf, backup)
    existing = main_cnf.read_text(encoding="utf-8", errors="replace")
    sep = "" if existing.endswith("\n") else "\n"
    main_cnf.write_text(
        existing + f"{sep}\n# --- Added by multi-LPAR provisioner ---\n" + "".join(additions),
        encoding="utf-8",
    )
    return [f"{main_cnf.name}: appended missing directives ({len(additions)})"]


def write_tk5_parm(
    lpar_dir: Path,
    *,
    cnsl_port: int,
    reader_port: int,
    herc_http_port: int,
    port_offset: int,
) -> None:
    """Write local_conf/tk5.parm so all secondary ports in tk5_default.cnf are isolated per LPAR."""
    local_conf = lpar_dir / "local_conf"
    local_conf.mkdir(parents=True, exist_ok=True)
    parm_path = local_conf / "tk5.parm"
    if parm_path.exists():
        bak = local_conf / "tk5.parm.bak"
        if not bak.exists():
            shutil.copy2(parm_path, bak)

    off = port_offset
    lines = [
        "# Generated by multi-LPAR provisioner (sourced by mvs_ipl before Hercules starts)",
        f"export CNSLPORT={cnsl_port}",
        f"export HTTPPORT={herc_http_port}",
        f"export RDRPORT={reader_port}",
        # CTCs for MVSDDT
        f"export DDTSRVCP={17610 + off}",
        f"export DDTSRVDP={17611 + off}",
        f"export DDTCLTCP={18610 + off}",
        f"export DDTCLTDP={18611 + off}",
        # NCP VTAM (0660-0663)
        f"export N660PORT={37051 + off}",
        f"export N661PORT={37052 + off}",
        f"export N662PORT={37053 + off}",
        f"export N663PORT={37054 + off}",
        # NCP TCAM (0664-0667)
        f"export N664PORT={37055 + off}",
        f"export N665PORT={37056 + off}",
        f"export N666PORT={37057 + off}",
        f"export N667PORT={37058 + off}",
        # 3791L (0668-066B)
        f"export N668PORT={37911 + off}",
        f"export N669PORT={37912 + off}",
        f"export N66APORT={37913 + off}",
        f"export N66BPORT={37914 + off}",
        # RJE stations (0670-0673)
        f"export R670PORT={37801 + off}",
        f"export R671PORT={37802 + off}",
        f"export R672PORT={37803 + off}",
        f"export R673PORT={37804 + off}",
        # TTY terminals (0680-0683)
        f"export T680PORT={33351 + off}",
        f"export T681PORT={33352 + off}",
        f"export T682PORT={33353 + off}",
        f"export T683PORT={33354 + off}",
        # 2741 terminals (0688-068F)
        f"export T688PORT={27411 + off}",
        f"export T689PORT={27412 + off}",
        f"export T68APORT={27413 + off}",
        f"export T68BPORT={27414 + off}",
        f"export T68CPORT={27415 + off}",
        f"export T68DPORT={27416 + off}",
        f"export T68EPORT={27417 + off}",
        f"export T68FPORT={27418 + off}",
        "",
    ]
    parm_path.write_text("\n".join(lines), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lpar-dir", required=True)
    parser.add_argument("--lpar-name", required=True)
    parser.add_argument("--lpar-num", required=True)
    parser.add_argument("--cpu-serial", required=True)
    parser.add_argument("--cpu-model", required=True)
    parser.add_argument("--cnsl-port", type=int, required=True)
    parser.add_argument("--reader-port", type=int, required=True)
    parser.add_argument("--herc-http-port", type=int, required=True)
    parser.add_argument("--port-offset", type=int, default=0)
    args = parser.parse_args()

    lpar_dir = Path(args.lpar_dir)
    cnf_files = sorted(
        list((lpar_dir / "conf").glob("*.cnf")) if (lpar_dir / "conf").is_dir() else []
    )
    cnf_files.extend(sorted(lpar_dir.glob("*.cnf")))

    if not cnf_files:
        raise SystemExit(f"No .cnf files found under {lpar_dir}")

    main_cnf = next((p for p in cnf_files if p.name.lower() == "tk5.cnf"), cnf_files[0])
    is_s370 = detect_s370_arch(cnf_files)
    ebcdic_reader_port = 3605 + (args.reader_port - 3505)

    global_seen = {k: False for k in DIRECTIVE_KEYS}
    all_changes: list[str] = []
    for cnf in cnf_files:
        all_changes.extend(
            patch_file(
                cnf,
                lpar_name=args.lpar_name,
                lpar_num=args.lpar_num,
                cpu_serial=args.cpu_serial,
                cpu_model=args.cpu_model,
                cnsl_port=args.cnsl_port,
                reader_port=args.reader_port,
                ebcdic_reader_port=ebcdic_reader_port,
                herc_http_port=args.herc_http_port,
                is_s370=is_s370,
                seen=global_seen,
            )
        )

    all_changes.extend(
        append_missing_to_main(
            main_cnf,
            lpar_name=args.lpar_name,
            cpu_serial=args.cpu_serial,
            cpu_model=args.cpu_model,
            cnsl_port=args.cnsl_port,
            reader_port=args.reader_port,
            herc_http_port=args.herc_http_port,
            is_s370=is_s370,
            seen=global_seen,
        )
    )

    write_tk5_parm(
        lpar_dir,
        cnsl_port=args.cnsl_port,
        reader_port=args.reader_port,
        herc_http_port=args.herc_http_port,
        port_offset=args.port_offset,
    )
    all_changes.append(f"local_conf/tk5.parm: port offset +{args.port_offset}, 010C -> {ebcdic_reader_port}")

    for line in all_changes:
        print("  [conf]", line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
