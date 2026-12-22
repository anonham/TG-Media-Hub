"""Prepare a dedicated test workspace. Dry-run and local only unless explicitly requested."""

import argparse
import asyncio
import json
import sys
from pathlib import Path

if __package__:
    from .harness import prep_local as local
    from .harness import prep_probes as probes
    from .harness import synthetic_media as media
else:
    from harness import prep_local as local
    from harness import prep_probes as probes
    from harness import synthetic_media as media


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # Do not echo arbitrary argument values (including accidental secrets).
        self.print_usage(sys.stderr)
        self.exit(2, "Invalid arguments. See --help.\n")


def parser():
    cli = Parser(description=__doc__, allow_abbrev=False)
    commands = cli.add_subparsers(dest="command", required=True)
    acl = commands.add_parser("fix-acl", allow_abbrev=False, help="Restrict only the fixed test paths")
    doctor = commands.add_parser("doctor", allow_abbrev=False, help="Read-only local checks")
    sample = commands.add_parser("make-sample", allow_abbrev=False, help="Preview or generate a synthetic fixture")
    init = commands.add_parser(
        "init-env", allow_abbrev=False, help="Move two closed test sessions and create a fresh .env"
    )
    for cmd in (acl, doctor, init, sample):
        cmd.add_argument("--root", type=Path, required=cmd != sample, help="tests/e2e_live (required for upload)")
        if cmd != doctor:
            cmd.add_argument("--apply", action="store_true", help="Perform the local changes")
    doctor.add_argument("--online", action="store_true", help="Separately approved Telegram and PikPak probes")
    doctor.add_argument("--sample", help="Exact remote basename for --online")
    for key in ("sender-session", "reader-session", "settings"):
        init.add_argument("--" + key, type=Path, required=key != "settings")
    init.add_argument("--sender", help="Verified Telegram user ID. Otherwise use a unique cached phone match")
    init.add_argument("--target", required=True)
    init.add_argument("--stage")
    init.add_argument("--remote-dir")
    sample.add_argument("--profile", choices=media.PROFILES, required=True)
    sample.add_argument("--output-dir", type=Path, required=True)
    sample.add_argument("--limit-mib", type=int, default=8, help="Test-only planner input")
    sample.add_argument("--upload", action="store_true", help="Separately approved single upload")
    sample.add_argument("--folder-id")
    sample.add_argument("--sha256", help="Pin the approved sample digest for upload")
    sample.add_argument("--max-bytes", type=int, default=0, help="Maximum synthetic source size for upload")
    return cli


def run(args):
    if args.command == "make-sample":
        if args.upload:
            probes.require_online("UPLOAD")
            if not (args.apply and args.root and args.folder_id and args.sha256 and args.max_bytes > 0):
                raise local.PrepError("Upload needs --apply, --root, --folder-id, --sha256 and --max-bytes")
            root = local.test_root(args.root)
            config = local.read_config(root / ".env")
        report = media.make_sample(args.output_dir, args.profile, args.limit_mib, apply=args.apply)
        if args.upload:
            if report["sha256"] != args.sha256:
                raise local.PrepError("Unexpected sample digest")
            if report["size_bytes"] > args.max_bytes:
                raise local.PrepError("Sample exceeds upload size limit")
            probes.check_pikpak(
                root,
                config,
                report["name"],
                upload=args.output_dir / report["name"],
                folder_id=args.folder_id,
                sha256=report["sha256"],
            )
            report["uploaded"] = True
        return report
    root = local.test_root(args.root)
    if args.command == "fix-acl":
        return local.fix_acl(root, apply=args.apply)
    if args.command == "init-env":
        return local.init_env(root, args)
    if args.online:
        probes.require_online("DOCTOR")
        if not args.sample:
            raise local.PrepError("Specify a remote sample basename")
    config = local.doctor(root)
    if args.online:
        asyncio.run(probes.check_telegram(root, config))
        probes.check_pikpak(root, config, args.sample)
    return {
        "local": "passed",
        "online": "passed" if args.online else "not checked",
        "staging": bool(config.get("E2E_STAGE_CHANNEL")),
    }


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        print(json.dumps(run(args), ensure_ascii=True))
    except local.PrepError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    except Exception as exc:
        print(
            f"{args.command} failed ({type(exc).__name__}). Check test inputs, permissions and locks.", file=sys.stderr
        )
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
