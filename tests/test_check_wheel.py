from __future__ import annotations

import base64
import hashlib
import platform
import struct
import subprocess
import sys
import sysconfig
import warnings
import zipfile
from collections.abc import Callable
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "check_wheel.py"
PYTHON_VERSION = "3.10"
ABI = "cp310"
DIST_INFO = "fluxion-1.0.0.dist-info"
LICENSE_PATH = f"{DIST_INFO}/licenses/LICENSE"
LICENSE_TEXT = (
    b"MIT License\n\n"
    b"Permission is hereby granted, free of charge, to any person obtaining a copy.\n"
)
MACOS_PLATFORM = "macosx_11_0_arm64"
MACOS_X86_64_PLATFORM = "macosx_11_0_x86_64"
LINUX_PLATFORM = "manylinux_2_17_x86_64"
LINUX_ALIAS = "manylinux2014_x86_64"
MUSLLINUX_PLATFORM = "musllinux_1_2_x86_64"
MACOS_EXTENSION = "fluxion/_core.cpython-310-darwin.so"
LINUX_EXTENSION = "fluxion/_core.cpython-310-x86_64-linux-gnu.so"
ZERO_DIGEST = base64.urlsafe_b64encode(b"\x00" * 32).rstrip(b"=").decode("ascii")


MACHO_HEADER_SIZE = 32
MACHO_SEGMENT_SIZE = 72
MACHO_SECTION_SIZE = 80
LC_SEGMENT_64 = 0x19
ARM64_CPU = 0x0100000C
X86_64_CPU = 0x01000007
MH_BUNDLE = 8
ELF_HEADER_SIZE = 64
ELF_PROGRAM_HEADER_SIZE = 56
PT_LOAD = 1
PT_DYNAMIC = 2
MAX_UINT64 = (1 << 64) - 1


def macho_header(
    *,
    cpu_type: int = ARM64_CPU,
    file_type: int = MH_BUNDLE,
    ncmds: int = 1,
    sizeofcmds: int = MACHO_SEGMENT_SIZE + MACHO_SECTION_SIZE,
) -> bytes:
    return struct.pack(
        "<IiiIIIII",
        0xFEEDFACF,
        cpu_type,
        0,
        file_type,
        ncmds,
        sizeofcmds,
        0,
        0,
    )


def macho_section(
    *,
    sectname: bytes = b"__text",
    segname: bytes = b"__TEXT",
    address: int = 0x1000,
    size: int = 16,
    offset: int = 184,
    flags: int = 0,
) -> bytes:
    return struct.pack(
        "<16s16sQQIIIIIIII",
        sectname,
        segname,
        address,
        size,
        offset,
        0,
        0,
        0,
        flags,
        0,
        0,
        0,
    )


def macho_segment(
    *,
    segname: bytes = b"__TEXT",
    vmaddr: int = 0,
    vmsize: int = 0x2000,
    fileoff: int = 0,
    filesize: int = 200,
    sections: tuple[bytes, ...] = (),
) -> bytes:
    cmdsize = MACHO_SEGMENT_SIZE + len(sections) * MACHO_SECTION_SIZE
    command = struct.pack(
        "<II16sQQQQiiII",
        LC_SEGMENT_64,
        cmdsize,
        segname,
        vmaddr,
        vmsize,
        fileoff,
        filesize,
        7,
        5,
        len(sections),
        0,
    )
    return command + b"".join(sections)


def macho_binary(cpu_type: int = ARM64_CPU) -> bytes:
    section = macho_section()
    segment = macho_segment(sections=(section,), filesize=200)
    return (
        macho_header(cpu_type=cpu_type, sizeofcmds=len(segment))
        + segment
        + b"\x00" * 16
    )


def macho_with_segment(
    *,
    vmaddr: int = 0,
    vmsize: int = 0x2000,
    fileoff: int = 0,
    filesize: int = 200,
    sections: tuple[bytes, ...] = (),
    body: bytes = b"\x00" * 16,
) -> bytes:
    segment = macho_segment(
        vmaddr=vmaddr,
        vmsize=vmsize,
        fileoff=fileoff,
        filesize=filesize,
        sections=sections,
    )
    return macho_header(cpu_type=ARM64_CPU, sizeofcmds=len(segment)) + segment + body


def macho_arm64() -> bytes:
    return macho_binary()


def macho_x86_64() -> bytes:
    return macho_binary(X86_64_CPU)


def elf_header(
    machine: int,
    *,
    version: int = 1,
    phoff: int = 0,
    phentsize: int = 0,
    phnum: int = 0,
    ehsize: int = ELF_HEADER_SIZE,
    file_type: int = 3,
) -> bytes:
    ident = b"\x7fELF" + bytes([2, 1, 1]) + b"\x00" * 9
    header = ident + struct.pack(
        "<HHIQQQIHHHHHH",
        file_type,
        machine,
        version,
        0,
        phoff,
        0,
        0,
        ehsize,
        phentsize,
        phnum,
        0,
        0,
        0,
    )
    assert len(header) == ELF_HEADER_SIZE
    return header


def elf_program_header(
    segment_type: int,
    *,
    offset: int,
    filesize: int,
    memsize: int,
    vaddr: int = 0,
    flags: int = 0,
    align: int = 0x1000,
) -> bytes:
    return struct.pack(
        "<IIQQQQQQ",
        segment_type,
        flags,
        offset,
        vaddr,
        0,
        filesize,
        memsize,
        align,
    )


def elf_with_phdrs(
    phdrs: tuple[bytes, ...], *, body: bytes = b"", machine: int = 62
) -> bytes:
    phoff = ELF_HEADER_SIZE
    header = elf_header(
        machine,
        phoff=phoff,
        phentsize=ELF_PROGRAM_HEADER_SIZE,
        phnum=len(phdrs),
    )
    return header + b"".join(phdrs) + body


def elf_x86_64(*, align: int = 0x1000) -> bytes:
    phdrs = (
        elf_program_header(
            PT_LOAD, offset=0, filesize=192, memsize=192, flags=5, align=align
        ),
        elf_program_header(
            PT_DYNAMIC,
            offset=176,
            filesize=16,
            memsize=16,
            vaddr=176,
            flags=6,
            align=align,
        ),
    )
    return elf_with_phdrs(phdrs, body=b"\x00" * 16)


def elf_aarch64() -> bytes:
    phdrs = (
        elf_program_header(PT_LOAD, offset=0, filesize=192, memsize=192, flags=5),
        elf_program_header(
            PT_DYNAMIC, offset=176, filesize=16, memsize=16, vaddr=176, flags=6
        ),
    )
    return elf_with_phdrs(phdrs, body=b"\x00" * 16, machine=183)


def is_linux_x86_64() -> bool:
    return sys.platform.startswith("linux") and platform.machine().lower() in {
        "x86_64",
        "amd64",
    }


def real_elf_path() -> Path | None:
    candidates = [
        Path("/lib/x86_64-linux-gnu/libc.so.6"),
        Path("/usr/lib/x86_64-linux-gnu/libc.so.6"),
        Path("/lib64/libc.so.6"),
        Path("/usr/lib64/libc.so.6"),
    ]
    libdir = sysconfig.get_config_var("LIBDIR")
    if isinstance(libdir, str) and libdir:
        candidates.append(Path(libdir) / "libc.so.6")
    for directory in (
        Path("/lib/x86_64-linux-gnu"),
        Path("/usr/lib/x86_64-linux-gnu"),
        Path("/lib64"),
        Path("/usr/lib64"),
    ):
        for name in ("libc.so.6", "libm.so.6", "libpthread.so.0", "libdl.so.2"):
            candidates.append(directory / name)

    seen: set[Path] = set()
    for path in candidates:
        if path in seen:
            continue
        seen.add(path)
        try:
            data = path.read_bytes()
        except OSError:
            continue
        if (
            len(data) >= ELF_HEADER_SIZE
            and data[:4] == b"\x7fELF"
            and data[4] == 2
            and data[5] == 1
            and data[6] == 1
            and struct.unpack_from("<H", data, 16)[0] == 3
            and struct.unpack_from("<H", data, 18)[0] == 62
        ):
            return path
    return None


REAL_ELF_PATH = real_elf_path()


def source_members() -> dict[str, bytes]:
    source_dir = ROOT / "python" / "fluxion"
    return {
        path.relative_to(ROOT / "python").as_posix(): path.read_bytes()
        for path in source_dir.rglob("*")
        if path.is_file()
        and (path.suffix in {".py", ".pyi"} or path.name == "py.typed")
    }


def metadata() -> bytes:
    return (
        b"Metadata-Version: 2.4\n"
        b"Name: fluxion\n"
        b"Version: 1.0.0\n"
        b"License: MIT\n"
        b"Requires-Python: >=3.10, <3.15\n"
    )


def wheel_metadata(tags: tuple[str, ...]) -> bytes:
    lines = [
        "Wheel-Version: 1.0",
        "Generator: test",
        "Root-Is-Purelib: false",
    ]
    lines.extend(f"Tag: {tag}" for tag in tags)
    return ("\n".join(lines) + "\n").encode()


def build_record(
    members: dict[str, bytes], record_path: str, algorithm: str = "sha256"
) -> str:
    lines = []
    for path, data in sorted(members.items()):
        digest = base64.urlsafe_b64encode(hashlib.new(algorithm, data).digest()).rstrip(
            b"="
        )
        lines.append(f"{path},{algorithm}={digest.decode('ascii')},{len(data)}")
    lines.append(f"{record_path},,")
    return "\n".join(lines) + "\n"


def replace_first_digest(text: str) -> str:
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if ",sha256=" not in line:
            continue
        fields = line.split(",")
        fields[1] = f"sha256={ZERO_DIGEST}"
        lines[index] = ",".join(fields)
        break
    return "\n".join(lines) + "\n"


def replace_first_size(text: str) -> str:
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if line.endswith(",,"):
            continue
        fields = line.split(",")
        fields[2] = "999999"
        lines[index] = ",".join(fields)
        break
    return "\n".join(lines) + "\n"


def remove_first_entry(text: str) -> str:
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if not line.endswith(",,"):
            del lines[index]
            break
    return "\n".join(lines) + "\n"


def malformed_record(text: str) -> str:
    return text.replace("\n", "\nnot,enough\n", 1)


def record_self_digest(text: str) -> str:
    return text.replace(
        f"{DIST_INFO}/RECORD,,",
        f"{DIST_INFO}/RECORD,sha256={ZERO_DIGEST},0",
    )


def unclosed_csv_quote(text: str) -> str:
    return text.replace("\n", ',"\n', 1)


def duplicate_first_entry(text: str) -> str:
    lines = text.splitlines()
    for line in lines:
        if not line.endswith(",,"):
            return "\n".join([*lines, line]) + "\n"
    return text


def non_urlsafe_digest(text: str) -> str:
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if line.endswith(",,"):
            continue
        fields = line.split(",")
        algorithm, _, encoded = fields[1].partition("=")
        fields[1] = f"{algorithm}=+{encoded[1:]}"
        lines[index] = ",".join(fields)
        break
    return "\n".join(lines) + "\n"


def make_wheel(
    tmp_path: Path,
    *,
    platform: str = "macos-arm64",
    python_version: str = PYTHON_VERSION,
    filename_platform: str | None = None,
    wheel_tags: tuple[str, ...] | None = None,
    binary: bytes | None = None,
    extension: str | None = None,
    extra_members: dict[str, bytes] | None = None,
    unrecorded_members: dict[str, bytes] | None = None,
    omit: tuple[str, ...] = (),
    include_record: bool = True,
    record_transform: Callable[[str], str] | None = None,
    record_algorithm: str = "sha256",
    duplicate: tuple[str, ...] = (),
    write_order: tuple[str, ...] = (),
    filename: str | None = None,
) -> Path:
    abi = f"cp{python_version.replace('.', '')}"
    extension_abi = python_version.replace(".", "")
    if filename_platform is None:
        filename_platform = (
            MACOS_PLATFORM if platform == "macos-arm64" else LINUX_PLATFORM
        )
    if wheel_tags is None:
        wheel_tags = (f"{abi}-{abi}-{filename_platform}",)
    if binary is None:
        binary = macho_arm64() if platform == "macos-arm64" else elf_x86_64()
    if extension is None:
        extension = (
            f"fluxion/_core.cpython-{extension_abi}-darwin.so"
            if platform == "macos-arm64"
            else f"fluxion/_core.cpython-{extension_abi}-x86_64-linux-gnu.so"
        )

    members = source_members()
    members[f"{DIST_INFO}/METADATA"] = metadata()
    members[f"{DIST_INFO}/WHEEL"] = wheel_metadata(wheel_tags)
    members[LICENSE_PATH] = LICENSE_TEXT
    members[extension] = binary
    if extra_members:
        members.update(extra_members)
    for name in omit:
        members.pop(name, None)

    record_path = f"{DIST_INFO}/RECORD"
    record = build_record(members, record_path, record_algorithm)
    if record_transform:
        record = record_transform(record)

    if filename is None:
        filename = f"fluxion-1.0.0-{abi}-{abi}-{filename_platform}.whl"
    wheel = tmp_path / filename
    unrecorded = unrecorded_members or {}
    ordered_names = [
        name for name in write_order if name in members or name in unrecorded
    ]
    with zipfile.ZipFile(wheel, "w", zipfile.ZIP_DEFLATED) as archive:
        for name in ordered_names:
            data = members[name] if name in members else unrecorded[name]
            archive.writestr(name, data)
        for name, data in members.items():
            if name not in ordered_names:
                archive.writestr(name, data)
        if include_record:
            archive.writestr(record_path, record.encode())
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            for name in duplicate:
                archive.writestr(name, members[name])
        for name, data in unrecorded.items():
            if name not in ordered_names:
                archive.writestr(name, data)
    return wheel


def run_validator(
    wheel: Path,
    platform: str = "macos-arm64",
    python_version: str = PYTHON_VERSION,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            str(wheel),
            "--python-version",
            python_version,
            "--platform",
            platform,
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )


def assert_valid(result: subprocess.CompletedProcess[str]) -> None:
    assert result.returncode == 0, result.stderr
    assert result.stdout.startswith("OK ")
    assert "wheel check failed" not in result.stderr


def assert_rejected(
    result: subprocess.CompletedProcess[str], fragment: str | None = None
) -> None:
    assert result.returncode != 0
    assert "wheel check failed:" in result.stderr
    assert "Traceback" not in result.stderr
    if fragment is not None:
        assert fragment in result.stderr


def test_valid_macos_arm64_wheel(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path)
    assert_valid(run_validator(wheel))


def test_valid_linux_manylinux_wheel(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, platform="linux-x86_64")
    assert_valid(run_validator(wheel, platform="linux-x86_64"))


def test_valid_compressed_linux_tags(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        filename_platform=f"{LINUX_PLATFORM}.{LINUX_ALIAS}",
        wheel_tags=(f"{ABI}-{ABI}-{LINUX_PLATFORM}", f"{ABI}-{ABI}-{LINUX_ALIAS}"),
    )
    assert_valid(run_validator(wheel, platform="linux-x86_64"))


def test_valid_multiple_macos_tags(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        filename_platform=f"{MACOS_PLATFORM}.macosx_12_0_arm64",
        wheel_tags=(
            f"{ABI}-{ABI}-{MACOS_PLATFORM}",
            f"{ABI}-{ABI}-macosx_12_0_arm64",
        ),
    )
    assert_valid(run_validator(wheel))


def test_valid_sha512_record(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        record_algorithm="sha512",
    )
    assert_valid(run_validator(wheel, platform="linux-x86_64"))


def test_valid_signature_files_are_not_recorded(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        unrecorded_members={
            f"{DIST_INFO}/RECORD.jws": b"signature",
            f"{DIST_INFO}/RECORD.p7s": b"signature",
        },
    )
    assert_valid(run_validator(wheel))


def test_rejects_arm64_macho_with_x86_64_filename(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        filename_platform=MACOS_X86_64_PLATFORM,
        wheel_tags=(f"{ABI}-{ABI}-{MACOS_X86_64_PLATFORM}",),
    )
    assert_rejected(run_validator(wheel))


def test_rejects_x86_64_macho_in_arm64_wheel(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, binary=macho_x86_64())
    assert_rejected(run_validator(wheel), "Mach-O CPU type")


def test_rejects_musllinux_as_manylinux(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        filename_platform=MUSLLINUX_PLATFORM,
        wheel_tags=(f"{ABI}-{ABI}-{MUSLLINUX_PLATFORM}",),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"))


def test_rejects_aarch64_elf_in_x86_64_wheel(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_aarch64(),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "ELF machine")


def test_rejects_filename_wheel_tag_mismatch(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        wheel_tags=("cp310-cp310-macosx_12_0_arm64",),
    )
    assert_rejected(run_validator(wheel))


def test_rejects_incompatible_python_abi(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        filename="fluxion-1.0.0-cp311-cp311-macosx_11_0_arm64.whl",
    )
    assert_rejected(run_validator(wheel), "expected Python tag")


def test_rejects_stale_record_hash(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, record_transform=replace_first_digest)
    assert_rejected(run_validator(wheel), "RECORD hash mismatch")


def test_rejects_incorrect_record_size(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, record_transform=replace_first_size)
    assert_rejected(run_validator(wheel), "RECORD size mismatch")


def test_rejects_missing_record_entry(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, record_transform=remove_first_entry)
    assert_rejected(run_validator(wheel), "RECORD is missing entry")


def test_rejects_malformed_zip(tmp_path: Path) -> None:
    wheel = tmp_path / "fluxion-1.0.0-cp310-cp310-macosx_11_0_arm64.whl"
    wheel.write_text("not a zip archive")
    assert_rejected(run_validator(wheel), "invalid ZIP archive")


def test_rejects_duplicate_archive_paths(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, duplicate=("fluxion/__init__.py",))
    assert_rejected(run_validator(wheel), "duplicate path")


@pytest.mark.parametrize(
    "unsafe_path",
    [
        "../escape.py",
        "/absolute.py",
        "fluxion\\bad.py",
        "fluxion/../bad.py",
        "fluxion//bad.py",
    ],
)
def test_rejects_unsafe_archive_paths(tmp_path: Path, unsafe_path: str) -> None:
    wheel = make_wheel(
        tmp_path,
        unrecorded_members={unsafe_path: b"unsafe"},
    )
    assert_rejected(run_validator(wheel))


@pytest.mark.parametrize(
    "missing_name",
    [
        f"{DIST_INFO}/METADATA",
        f"{DIST_INFO}/WHEEL",
    ],
)
def test_rejects_missing_metadata(tmp_path: Path, missing_name: str) -> None:
    wheel = make_wheel(tmp_path, omit=(missing_name,))
    assert_rejected(run_validator(wheel))


def test_rejects_missing_record(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, include_record=False)
    assert_rejected(run_validator(wheel))


def test_rejects_record_self_hash(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, record_transform=record_self_digest)
    assert_rejected(run_validator(wheel), "RECORD must have an empty hash and size")


def test_rejects_unclosed_record_quote(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, record_transform=unclosed_csv_quote)
    assert_rejected(run_validator(wheel), "malformed RECORD CSV")


def test_rejects_duplicate_record_entries(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, record_transform=duplicate_first_entry)
    assert_rejected(run_validator(wheel), "duplicate path")


@pytest.mark.parametrize(
    "platform_tag",
    [
        "linux_x86_64",
        "manylinux_2_17_aarch64",
        "manylinux_2_5_x86_64",
        "manylinux_2_12_x86_64",
        "manylinux2010_x86_64",
        "manylinux_2_28_x86_64",
    ],
)
def test_rejects_linux_platform_tags_without_required_target(
    tmp_path: Path, platform_tag: str
) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        filename_platform=platform_tag,
        wheel_tags=(f"{ABI}-{ABI}-{platform_tag}",),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"))


def test_rejects_missing_native_extension(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, omit=(MACOS_EXTENSION,))
    assert_rejected(run_validator(wheel), "expected exactly one native extension")


@pytest.mark.parametrize(
    "unexpected_extension",
    [
        "fluxion/evil.so",
        "fluxion/evil.SO",
        "fluxion/evil.So",
        "fluxion/nested/evil.so",
        "fluxion/nested/evil.SO",
        "fluxion/evil.pyd",
        "fluxion/evil.PYD",
        "fluxion/evil.Pyd",
        "fluxion/nested/evil.pyd",
        "fluxion/nested/evil.PYD",
    ],
)
def test_rejects_unexpected_native_extensions(
    tmp_path: Path, unexpected_extension: str
) -> None:
    wheel = make_wheel(tmp_path, extra_members={unexpected_extension: b"x"})
    assert_rejected(run_validator(wheel), "unexpected native extension")


@pytest.mark.parametrize(
    "extension",
    [
        "fluxion/_core.cpython-310-darwin.SO",
        "fluxion/_CORE.cpython-310-darwin.so",
        "fluxion/_core.CPYTHON-310-darwin.so",
    ],
)
def test_rejects_case_variants_of_expected_native_extension(
    tmp_path: Path, extension: str
) -> None:
    wheel = make_wheel(tmp_path, extension=extension)
    assert_rejected(run_validator(wheel), "unexpected name")


def test_rejects_multiple_core_extension_candidates(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, extra_members={"fluxion/_core.evil.so": b"x"})
    assert_rejected(run_validator(wheel), "expected exactly one native extension")


def test_rejects_malformed_record_csv(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, record_transform=malformed_record)
    assert_rejected(run_validator(wheel), "malformed RECORD row")


def test_rejects_invalid_wheel_filename(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        filename="fluxion-1.0.0-cp310-cp310.whl",
    )
    assert_rejected(run_validator(wheel), "unexpected wheel filename")


def test_rejects_invalid_tag_metadata(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        wheel_tags=("cp310-cp310",),
    )
    assert_rejected(run_validator(wheel), "malformed WHEEL tag")


def test_rejects_signature_listed_in_record(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={f"{DIST_INFO}/RECORD.jws": b"signature"},
    )
    assert_rejected(run_validator(wheel), "RECORD must not list signature file")


@pytest.mark.parametrize("python_version", ["3.10", "3.11", "3.12", "3.13", "3.14"])
@pytest.mark.parametrize("platform", ["macos-arm64", "linux-x86_64"])
def test_accepts_canonical_extension_names(
    tmp_path: Path, python_version: str, platform: str
) -> None:
    wheel = make_wheel(tmp_path, python_version=python_version, platform=platform)
    assert_valid(run_validator(wheel, platform=platform, python_version=python_version))


@pytest.mark.parametrize(
    "extension",
    [
        "fluxion/_core.cpython-310-x86_64-darwin.so",
        "fluxion/_core.cpython-310-arm64-darwin.so",
        "fluxion/_core.cpython-310-darwin.pyd",
    ],
)
def test_rejects_noncanonical_macos_extension_names(
    tmp_path: Path, extension: str
) -> None:
    wheel = make_wheel(tmp_path, extension=extension)
    assert_rejected(run_validator(wheel), "unexpected name")


@pytest.mark.parametrize(
    "extension",
    [
        "fluxion/_core.cpython-310-x86_64-linux.so",
        "fluxion/_core.cpython-310-x86_64-linux-gnux.so",
        "fluxion/_core.cpython-310-aarch64-linux-gnu.so",
    ],
)
def test_rejects_noncanonical_linux_extension_names(
    tmp_path: Path, extension: str
) -> None:
    wheel = make_wheel(tmp_path, platform="linux-x86_64", extension=extension)
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "unexpected name")


@pytest.mark.parametrize("algorithm", ["md5", "sha1", "sha224"])
def test_rejects_weak_record_hashes(tmp_path: Path, algorithm: str) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        record_algorithm=algorithm,
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "weaker than sha256")


def test_valid_sha256_record(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, platform="linux-x86_64", record_algorithm="sha256")
    assert_valid(run_validator(wheel, platform="linux-x86_64"))


def test_valid_linux_alias_only_wheel(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        filename_platform=LINUX_ALIAS,
        wheel_tags=(f"{ABI}-{ABI}-{LINUX_ALIAS}",),
    )
    assert_valid(run_validator(wheel, platform="linux-x86_64"))


def test_valid_linux_target_with_newer_manylinux(tmp_path: Path) -> None:
    newer = "manylinux_2_28_x86_64"
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        filename_platform=f"{LINUX_PLATFORM}.{newer}",
        wheel_tags=(f"{ABI}-{ABI}-{LINUX_PLATFORM}", f"{ABI}-{ABI}-{newer}"),
    )
    assert_valid(run_validator(wheel, platform="linux-x86_64"))


def test_rejects_newer_manylinux_without_target(tmp_path: Path) -> None:
    newer = "manylinux_2_28_x86_64"
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        filename_platform=newer,
        wheel_tags=(f"{ABI}-{ABI}-{newer}",),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "required platform")


def test_rejects_wrong_arch_manylinux_with_target(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        filename_platform=f"{LINUX_PLATFORM}.manylinux_2_17_aarch64",
        wheel_tags=(
            f"{ABI}-{ABI}-{LINUX_PLATFORM}",
            f"{ABI}-{ABI}-manylinux_2_17_aarch64",
        ),
    )
    assert_rejected(
        run_validator(wheel, platform="linux-x86_64"), "unexpected platform tag"
    )


@pytest.mark.parametrize(
    "additional_platform",
    [
        "manylinux_2_5_x86_64",
        "manylinux_2_12_x86_64",
        "manylinux2010_x86_64",
    ],
)
def test_valid_linux_lower_manylinux_with_target(
    tmp_path: Path, additional_platform: str
) -> None:
    # Lower glibc baselines are more broadly compatible, so additional tags are
    # valid as long as the required 2.17/2014 baseline is also declared.
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        filename_platform=f"{LINUX_PLATFORM}.{additional_platform}",
        wheel_tags=(
            f"{ABI}-{ABI}-{LINUX_PLATFORM}",
            f"{ABI}-{ABI}-{additional_platform}",
        ),
    )
    assert_valid(run_validator(wheel, platform="linux-x86_64"))


@pytest.mark.parametrize(
    "equivalent_platform",
    [
        "manylinux_2_12_x86_64",
        "manylinux2010_x86_64",
    ],
)
def test_equivalent_linux_aliases_have_consistent_behavior(
    tmp_path: Path, equivalent_platform: str
) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        filename_platform=f"{LINUX_PLATFORM}.{equivalent_platform}",
        wheel_tags=(
            f"{ABI}-{ABI}-{LINUX_PLATFORM}",
            f"{ABI}-{ABI}-{equivalent_platform}",
        ),
    )
    assert_valid(run_validator(wheel, platform="linux-x86_64"))


@pytest.mark.parametrize(
    "malformed_platform",
    [
        "manylinux_2_x86_64",
        "manylinux_2_017_x86_64",
        "manylinux_2_17_x86_64_extra",
        "manylinux2016_x86_64",
    ],
)
def test_rejects_malformed_manylinux_platforms(
    tmp_path: Path, malformed_platform: str
) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        filename_platform=f"{LINUX_PLATFORM}.{malformed_platform}",
        wheel_tags=(
            f"{ABI}-{ABI}-{LINUX_PLATFORM}",
            f"{ABI}-{ABI}-{malformed_platform}",
        ),
    )
    assert_rejected(
        run_validator(wheel, platform="linux-x86_64"), "unexpected platform tag"
    )


def test_accepts_metadata_body_with_header_like_lines(tmp_path: Path) -> None:
    custom = metadata() + (
        b"\nLong description.\nName: evil\nVersion: 9.9.9\nRequires-Dist: numpy\n"
    )
    wheel = make_wheel(
        tmp_path,
        extra_members={f"{DIST_INFO}/METADATA": custom},
    )
    assert_valid(run_validator(wheel))


def test_accepts_folded_requires_python(tmp_path: Path) -> None:
    custom = (
        b"Metadata-Version: 2.4\n"
        b"Name: fluxion\n"
        b"Version: 1.0.0\n"
        b"License: MIT\n"
        b"Requires-Python: >=3.10, <3.15\n"
        b"\t\n"
    )
    wheel = make_wheel(
        tmp_path,
        extra_members={f"{DIST_INFO}/METADATA": custom},
    )
    assert_valid(run_validator(wheel))


def test_rejects_folded_requires_python_range(tmp_path: Path) -> None:
    custom = (
        b"Metadata-Version: 2.4\n"
        b"Name: fluxion\n"
        b"Version: 1.0.0\n"
        b"License: MIT\n"
        b"Requires-Python: >=3.10, <3.15,\n"
        b" <3.16\n"
    )
    wheel = make_wheel(
        tmp_path,
        extra_members={f"{DIST_INFO}/METADATA": custom},
    )
    assert_rejected(run_validator(wheel), "unexpected Requires-Python metadata")


def test_rejects_duplicate_metadata_header(tmp_path: Path) -> None:
    custom = (
        b"Metadata-Version: 2.4\n"
        b"Name: fluxion\n"
        b"Name: evil\n"
        b"Version: 1.0.0\n"
        b"License: MIT\n"
        b"Requires-Python: >=3.10, <3.15\n"
    )
    wheel = make_wheel(
        tmp_path,
        extra_members={f"{DIST_INFO}/METADATA": custom},
    )
    assert_rejected(run_validator(wheel), "unexpected package name metadata")


def test_rejects_missing_required_metadata(tmp_path: Path) -> None:
    custom = (
        b"Metadata-Version: 2.4\n"
        b"Name: fluxion\n"
        b"Version: 1.0.0\n"
        b"Requires-Python: >=3.10, <3.15\n"
    )
    wheel = make_wheel(
        tmp_path,
        extra_members={f"{DIST_INFO}/METADATA": custom},
    )
    assert_rejected(run_validator(wheel), "unexpected License metadata")


@pytest.mark.parametrize("version", ["2.1", "2.2", "2.3", "2.4"])
def test_accepts_supported_metadata_versions(tmp_path: Path, version: str) -> None:
    custom = metadata().replace(
        b"Metadata-Version: 2.4\n",
        f"Metadata-Version: {version}\n".encode(),
    )
    wheel = make_wheel(
        tmp_path,
        extra_members={f"{DIST_INFO}/METADATA": custom},
    )
    assert_valid(run_validator(wheel))


@pytest.mark.parametrize(
    "custom, fragment",
    [
        (
            metadata().replace(b"Metadata-Version: 2.4\n", b""),
            "expected exactly one Metadata-Version header",
        ),
        (
            metadata().replace(
                b"Metadata-Version: 2.4\n",
                b"Metadata-Version: 2\n",
            ),
            "malformed Metadata-Version",
        ),
        (
            metadata().replace(
                b"Metadata-Version: 2.4\n",
                b"Metadata-Version: 2.4.0\n",
            ),
            "malformed Metadata-Version",
        ),
        (
            metadata().replace(
                b"Metadata-Version: 2.4\n",
                b"Metadata-Version: 2.0\n",
            ),
            "unsupported Metadata-Version",
        ),
        (
            metadata().replace(
                b"Metadata-Version: 2.4\n",
                b"Metadata-Version: 3.0\n",
            ),
            "unsupported Metadata-Version",
        ),
        (
            metadata().replace(
                b"Metadata-Version: 2.4\n",
                b"Metadata-Version: 999\n",
            ),
            "malformed Metadata-Version",
        ),
        (
            metadata() + b"Metadata-Version: 2.4\n",
            "expected exactly one Metadata-Version header",
        ),
    ],
)
def test_rejects_invalid_metadata_versions(
    tmp_path: Path, custom: bytes, fragment: str
) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={f"{DIST_INFO}/METADATA": custom},
    )
    assert_rejected(run_validator(wheel), fragment)


@pytest.mark.parametrize(
    "custom, fragment",
    [
        (
            wheel_metadata((f"{ABI}-{ABI}-{MACOS_PLATFORM}",)).replace(
                b"Wheel-Version: 1.0\n", b""
            ),
            "expected exactly one Wheel-Version header",
        ),
        (
            wheel_metadata((f"{ABI}-{ABI}-{MACOS_PLATFORM}",)).replace(
                b"Wheel-Version: 1.0\n", b"Wheel-Version: 1\n"
            ),
            "malformed Wheel-Version",
        ),
        (
            wheel_metadata((f"{ABI}-{ABI}-{MACOS_PLATFORM}",)).replace(
                b"Wheel-Version: 1.0\n", b"Wheel-Version: 1.0.0\n"
            ),
            "malformed Wheel-Version",
        ),
        (
            wheel_metadata((f"{ABI}-{ABI}-{MACOS_PLATFORM}",)).replace(
                b"Wheel-Version: 1.0\n", b"Wheel-Version: 1.1\n"
            ),
            "unsupported Wheel-Version",
        ),
        (
            wheel_metadata((f"{ABI}-{ABI}-{MACOS_PLATFORM}",)).replace(
                b"Wheel-Version: 1.0\n", b"Wheel-Version: 2.0\n"
            ),
            "unsupported Wheel-Version",
        ),
        (
            wheel_metadata((f"{ABI}-{ABI}-{MACOS_PLATFORM}",))
            + b"Wheel-Version: 1.0\n",
            "expected exactly one Wheel-Version header",
        ),
    ],
)
def test_rejects_invalid_wheel_versions(
    tmp_path: Path, custom: bytes, fragment: str
) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={f"{DIST_INFO}/WHEEL": custom},
    )
    assert_rejected(run_validator(wheel), fragment)


def test_rejects_missing_license_file(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, omit=(LICENSE_PATH,))
    assert_rejected(run_validator(wheel), "licenses/LICENSE")


def test_rejects_license_file_without_mit_text(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, extra_members={LICENSE_PATH: b"not a license\n"})
    assert_rejected(run_validator(wheel), "does not contain MIT license text")


def test_rejects_malformed_metadata(tmp_path: Path) -> None:
    custom = (
        b"Metadata-Version: 2.4\n"
        b"Name fluxion\n"
        b"Version: 1.0.0\n"
        b"License: MIT\n"
        b"Requires-Python: >=3.10, <3.15\n"
    )
    wheel = make_wheel(
        tmp_path,
        extra_members={f"{DIST_INFO}/METADATA": custom},
    )
    assert_rejected(run_validator(wheel), "malformed METADATA")


def test_rejects_inconsistent_macho_load_commands(tmp_path: Path) -> None:
    binary = struct.pack(
        "<IiiIIIII",
        0xFEEDFACF,
        0x0100000C,
        0,
        6,
        999,
        999,
        0,
        0,
    )
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "load command")


def test_rejects_truncated_macho_header(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, binary=macho_arm64()[:16])
    assert_rejected(run_validator(wheel), "truncated Mach-O header")


def test_rejects_macho_with_zero_load_commands(tmp_path: Path) -> None:
    binary = macho_header(ncmds=0, sizeofcmds=0)
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "no load commands")


def test_rejects_macho_command_with_invalid_size(tmp_path: Path) -> None:
    binary = macho_header(ncmds=1, sizeofcmds=8) + struct.pack("<II", LC_SEGMENT_64, 4)
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "invalid Mach-O load command size")


def test_rejects_macho_command_exceeding_sizeofcmds(tmp_path: Path) -> None:
    binary = macho_header(ncmds=1, sizeofcmds=8) + struct.pack("<II", LC_SEGMENT_64, 16)
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "exceeds sizeofcmds")


def test_rejects_truncated_macho_load_commands(tmp_path: Path) -> None:
    binary = macho_header(ncmds=1, sizeofcmds=16) + b"\x00" * 8
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "truncated Mach-O load commands")


def test_rejects_macho_segment_with_truncated_sections(tmp_path: Path) -> None:
    command = struct.pack(
        "<II16sQQQQiiII",
        LC_SEGMENT_64,
        MACHO_SEGMENT_SIZE,
        b"__TEXT",
        0,
        0x1000,
        0,
        200,
        7,
        5,
        1,
        0,
    )
    binary = macho_header(ncmds=1, sizeofcmds=len(command)) + command
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "truncated Mach-O segment sections")


def test_rejects_macho_segment_exceeding_file_bounds(tmp_path: Path) -> None:
    command = macho_segment(sections=(), filesize=9999)
    binary = macho_header(ncmds=1, sizeofcmds=len(command)) + command
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "Mach-O segment exceeds file bounds")


def test_rejects_macho_section_exceeding_segment_bounds(tmp_path: Path) -> None:
    section = macho_section(offset=184, size=16)
    command = macho_segment(sections=(section,), filesize=190)
    binary = macho_header(ncmds=1, sizeofcmds=len(command)) + command + b"\x00" * 16
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "Mach-O section exceeds segment bounds")


def test_accepts_valid_macho_file_backed_section(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, binary=macho_arm64())
    assert_valid(run_validator(wheel))


def test_rejects_macho_section_below_segment_virtual_range(tmp_path: Path) -> None:
    section = macho_section(address=0x800, size=16)
    binary = macho_with_segment(
        vmaddr=0x1000, vmsize=0x1000, sections=(section,), filesize=200
    )
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "segment virtual bounds")


def test_rejects_macho_section_above_segment_virtual_range(tmp_path: Path) -> None:
    section = macho_section(address=0x2000, size=16)
    binary = macho_with_segment(
        vmaddr=0, vmsize=0x1000, sections=(section,), filesize=200
    )
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "segment virtual bounds")


def test_rejects_macho_section_virtual_range_overflow(tmp_path: Path) -> None:
    section = macho_section(address=MAX_UINT64 - 8, size=16)
    binary = macho_with_segment(
        vmaddr=0, vmsize=MAX_UINT64, sections=(section,), filesize=200
    )
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "section virtual range overflows")


def test_rejects_macho_segment_virtual_range_overflow(tmp_path: Path) -> None:
    binary = macho_with_segment(vmaddr=MAX_UINT64 - 8, vmsize=16, filesize=0, body=b"")
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "segment virtual range overflows")


def test_accepts_valid_macho_zerofill_section(tmp_path: Path) -> None:
    section = macho_section(address=0x1000, size=16, offset=0, flags=1)
    binary = macho_with_segment(
        vmaddr=0, vmsize=0x2000, sections=(section,), filesize=200
    )
    wheel = make_wheel(tmp_path, binary=binary)
    assert_valid(run_validator(wheel))


def test_rejects_macho_zerofill_section_outside_segment_virtual_range(
    tmp_path: Path,
) -> None:
    section = macho_section(address=0x2000, size=16, offset=0, flags=1)
    binary = macho_with_segment(
        vmaddr=0, vmsize=0x2000, sections=(section,), filesize=200
    )
    wheel = make_wheel(tmp_path, binary=binary)
    assert_rejected(run_validator(wheel), "segment virtual bounds")


def test_rejects_elf_with_zero_program_headers(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_header(62),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "no program headers")


def test_rejects_elf_without_dynamic_segment(tmp_path: Path) -> None:
    phdrs = (elf_program_header(PT_LOAD, offset=0, filesize=120, memsize=120, flags=5),)
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_with_phdrs(phdrs),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "no dynamic segment")


def test_rejects_elf_with_invalid_program_header_size(tmp_path: Path) -> None:
    binary = elf_header(62, phoff=64, phentsize=32, phnum=1) + b"\x00" * 32
    wheel = make_wheel(tmp_path, platform="linux-x86_64", binary=binary)
    assert_rejected(
        run_validator(wheel, platform="linux-x86_64"),
        "invalid ELF program header size",
    )


def test_rejects_elf_with_out_of_bounds_dynamic_segment(tmp_path: Path) -> None:
    phdrs = (
        elf_program_header(PT_LOAD, offset=0, filesize=192, memsize=192, flags=5),
        elf_program_header(PT_DYNAMIC, offset=999, filesize=16, memsize=16, flags=6),
    )
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_with_phdrs(phdrs, body=b"\x00" * 16),
    )
    assert_rejected(
        run_validator(wheel, platform="linux-x86_64"), "ELF segment exceeds file bounds"
    )


@pytest.mark.parametrize("align", [0, 1])
def test_accepts_elf_without_alignment_constraint(tmp_path: Path, align: int) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_x86_64(align=align),
    )
    assert_valid(run_validator(wheel, platform="linux-x86_64"))


def test_accepts_valid_elf_power_of_two_alignment(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_x86_64(align=0x2000),
    )
    assert_valid(run_validator(wheel, platform="linux-x86_64"))


def test_rejects_elf_non_power_of_two_alignment(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_x86_64(align=3),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "not a power of two")


def test_rejects_elf_load_offset_virtual_address_incongruence(
    tmp_path: Path,
) -> None:
    phdrs = (
        elf_program_header(
            PT_LOAD, offset=0, filesize=192, memsize=192, vaddr=1, flags=5
        ),
        elf_program_header(
            PT_DYNAMIC,
            offset=176,
            filesize=16,
            memsize=16,
            vaddr=176,
            flags=6,
        ),
    )
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_with_phdrs(phdrs, body=b"\x00" * 16),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "not aligned")


def test_rejects_elf_dynamic_offset_virtual_address_incongruence(
    tmp_path: Path,
) -> None:
    phdrs = (
        elf_program_header(PT_LOAD, offset=0, filesize=192, memsize=192, flags=5),
        elf_program_header(
            PT_DYNAMIC,
            offset=176,
            filesize=16,
            memsize=16,
            vaddr=177,
            flags=6,
        ),
    )
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_with_phdrs(phdrs, body=b"\x00" * 16),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "not aligned")


def test_rejects_elf_dynamic_outside_load_file_range(tmp_path: Path) -> None:
    phdrs = (
        elf_program_header(PT_LOAD, offset=0, filesize=100, memsize=100, flags=5),
        elf_program_header(
            PT_DYNAMIC,
            offset=176,
            filesize=16,
            memsize=16,
            vaddr=176,
            flags=6,
        ),
    )
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_with_phdrs(phdrs, body=b"\x00" * 16),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "not contained")


def test_rejects_elf_dynamic_outside_load_memory_range(tmp_path: Path) -> None:
    phdrs = (
        elf_program_header(PT_LOAD, offset=0, filesize=192, memsize=192, flags=5),
        elf_program_header(
            PT_DYNAMIC,
            offset=176,
            filesize=16,
            memsize=16,
            vaddr=0x1000 + 176,
            flags=6,
        ),
    )
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_with_phdrs(phdrs, body=b"\x00" * 16),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "not contained")


def test_rejects_elf_load_file_size_exceeding_memory_size(tmp_path: Path) -> None:
    phdrs = (
        elf_program_header(PT_LOAD, offset=0, filesize=192, memsize=100, flags=5),
        elf_program_header(
            PT_DYNAMIC,
            offset=176,
            filesize=16,
            memsize=16,
            vaddr=176,
            flags=6,
        ),
    )
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_with_phdrs(phdrs, body=b"\x00" * 16),
    )
    assert_rejected(
        run_validator(wheel, platform="linux-x86_64"),
        "file size exceeds memory size",
    )


def test_rejects_elf_load_virtual_range_overflow(tmp_path: Path) -> None:
    phdrs = (
        elf_program_header(
            PT_LOAD,
            offset=0,
            filesize=0,
            memsize=16,
            vaddr=MAX_UINT64 - 8,
            flags=5,
            align=1,
        ),
    )
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_with_phdrs(phdrs),
    )
    assert_rejected(
        run_validator(wheel, platform="linux-x86_64"),
        "virtual range overflows",
    )


def test_rejects_elf_dynamic_virtual_range_overflow(tmp_path: Path) -> None:
    phdrs = (
        elf_program_header(PT_LOAD, offset=0, filesize=192, memsize=192, flags=5),
        elf_program_header(
            PT_DYNAMIC,
            offset=176,
            filesize=16,
            memsize=16,
            vaddr=MAX_UINT64 - 8,
            flags=6,
            align=1,
        ),
    )
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_with_phdrs(phdrs, body=b"\x00" * 16),
    )
    assert_rejected(
        run_validator(wheel, platform="linux-x86_64"),
        "virtual range overflows",
    )


def test_valid_real_linux_elf_shared_object(tmp_path: Path) -> None:
    if not is_linux_x86_64():
        pytest.skip("real ELF validation requires Linux x86_64")
    if REAL_ELF_PATH is None:
        pytest.fail("no suitable x86_64 ELF shared object found")
    assert REAL_ELF_PATH is not None
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=REAL_ELF_PATH.read_bytes(),
    )
    assert_valid(run_validator(wheel, platform="linux-x86_64"))


def test_rejects_elf_with_invalid_header_version(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_header(62, version=0),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "ELF header version")


def test_rejects_elf_with_out_of_bounds_program_headers(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_header(62, phoff=99999, phentsize=56, phnum=3),
    )
    assert_rejected(run_validator(wheel, platform="linux-x86_64"), "program header")


def test_rejects_truncated_elf_header(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        platform="linux-x86_64",
        binary=elf_x86_64()[:63],
    )
    assert_rejected(
        run_validator(wheel, platform="linux-x86_64"), "too short to be ELF"
    )


def test_rejects_compressed_wheel_tag(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        filename_platform=f"{MACOS_PLATFORM}.macosx_12_0_arm64",
        wheel_tags=(f"{ABI}-{ABI}-{MACOS_PLATFORM}.macosx_12_0_arm64",),
    )
    assert_rejected(run_validator(wheel), "malformed WHEEL tag")


def test_rejects_non_urlsafe_record_digest(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path, record_transform=non_urlsafe_digest)
    assert_rejected(run_validator(wheel), "non-URL-safe")


def test_accepts_urlsafe_record_digest(tmp_path: Path) -> None:
    wheel = make_wheel(tmp_path)
    with zipfile.ZipFile(wheel) as archive:
        record = archive.read(f"{DIST_INFO}/RECORD").decode()
    py_typed_line = next(
        line for line in record.splitlines() if line.startswith("fluxion/py.typed,")
    )
    digest = py_typed_line.split(",")[1]
    assert "-" in digest and "_" in digest
    assert_valid(run_validator(wheel))


def test_rejects_multiple_dist_info_directories(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={"evil-1.0.dist-info/foo.txt": b"evil"},
    )
    assert_rejected(run_validator(wheel), "unexpected .dist-info directories")


def test_rejects_case_insensitive_archive_paths(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={"Fluxion/__init__.py": b"x"},
    )
    assert_rejected(run_validator(wheel), "case-insensitive duplicate path")


@pytest.mark.parametrize("file_first", [False, True])
def test_rejects_file_directory_prefix_collisions(
    tmp_path: Path, file_first: bool
) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={"fluxion": b"x"},
        write_order=("fluxion",) if file_first else (),
    )
    assert_rejected(run_validator(wheel), "file/directory collision")


def test_rejects_unicode_normalization_collisions(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={
            "fluxion/caf\u00e9.py": b"nfc",
            "fluxion/cafe\u0301.py": b"nfd",
        },
    )
    assert_rejected(run_validator(wheel), "Unicode normalization collision")


def test_rejects_implicit_unicode_directory_collisions(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={
            "fluxion/caf\u00e9/x.txt": b"nfc",
            "fluxion/cafe\u0301/y.txt": b"nfd",
        },
    )
    assert_rejected(run_validator(wheel), "duplicate directory path")


@pytest.mark.parametrize("directory_first", [False, True])
def test_rejects_implicit_explicit_unicode_directory_collisions(
    tmp_path: Path, directory_first: bool
) -> None:
    directory = "fluxion/caf\u00e9/"
    wheel = make_wheel(
        tmp_path,
        extra_members={"fluxion/cafe\u0301/x.txt": b"nfd"},
        unrecorded_members={directory: b""},
        write_order=(directory,) if directory_first else (),
    )
    assert_rejected(run_validator(wheel), "duplicate directory path")


def test_accepts_distinct_unicode_directory_names(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={
            "fluxion/caf\u00e9/x.txt": b"nfc",
            "fluxion/na\u00efve/y.txt": b"nfc",
        },
    )
    assert_valid(run_validator(wheel))


def test_rejects_nested_dist_info_directories(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={f"{DIST_INFO}/evil.dist-info/foo.txt": b"evil"},
    )
    assert_rejected(run_validator(wheel), "unexpected .dist-info")


@pytest.mark.parametrize(
    "name, fragment",
    [
        ("fluxion./__init__.py", "Windows-unsafe path"),
        ("fluxion /__init__.py", "Windows-unsafe path"),
        ("fluxion/py.typed.", "Windows-unsafe path"),
        ("fluxion/py.typed ", "Windows-unsafe path"),
        (f"{DIST_INFO}/evil./foo.txt", "Windows-unsafe path"),
        (f"{DIST_INFO}/evil /foo.txt", "Windows-unsafe path"),
        (f"{DIST_INFO}./METADATA", "Windows-unsafe path"),
        (f"{DIST_INFO} /METADATA", "Windows-unsafe path"),
        (f"{DIST_INFO}/evil.dist-info./foo.txt", "Windows-unsafe path"),
        (f"{DIST_INFO}/evil.dist-info /foo.txt", "Windows-unsafe path"),
        ("EVIL.DIST-INFO/METADATA", "unexpected .dist-info"),
        (f"{DIST_INFO}/EVIL.DIST-INFO/foo.txt", "unexpected .dist-info"),
    ],
)
def test_rejects_windows_unsafe_and_uppercase_dist_info_paths(
    tmp_path: Path, name: str, fragment: str
) -> None:
    wheel = make_wheel(tmp_path, extra_members={name: b"x"})
    assert_rejected(run_validator(wheel), fragment)


@pytest.mark.parametrize(
    "name",
    ["fluxion./", "fluxion /", f"{DIST_INFO}./", f"{DIST_INFO} /"],
)
def test_rejects_windows_unsafe_explicit_directory_entries(
    tmp_path: Path, name: str
) -> None:
    wheel = make_wheel(tmp_path, unrecorded_members={name: b""})
    assert_rejected(run_validator(wheel), "Windows-unsafe path")


@pytest.mark.parametrize(
    "name",
    ["EVIL.DIST-INFO/", f"{DIST_INFO}/EVIL.DIST-INFO/"],
)
def test_rejects_uppercase_dist_info_directory_entries(
    tmp_path: Path, name: str
) -> None:
    wheel = make_wheel(tmp_path, unrecorded_members={name: b""})
    assert_rejected(run_validator(wheel), "unexpected .dist-info")


@pytest.mark.parametrize("extra_first", [False, True])
def test_rejects_windows_normalization_collisions(
    tmp_path: Path, extra_first: bool
) -> None:
    extra = "fluxion./__init__.py"
    wheel = make_wheel(
        tmp_path,
        extra_members={extra: b"x"},
        write_order=(extra,) if extra_first else (),
    )
    assert_rejected(run_validator(wheel), "Windows-unsafe path")


@pytest.mark.parametrize("file_first", [False, True])
def test_rejects_case_insensitive_file_directory_collisions(
    tmp_path: Path, file_first: bool
) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={"Fluxion": b"x"},
        write_order=("Fluxion",) if file_first else (),
    )
    assert_rejected(run_validator(wheel), "file/directory collision")


@pytest.mark.parametrize("directory_first", [False, True])
def test_rejects_case_insensitive_directory_collisions(
    tmp_path: Path, directory_first: bool
) -> None:
    extra = "Fluxion/"
    wheel = make_wheel(
        tmp_path,
        extra_members={extra: b""},
        write_order=(extra,) if directory_first else (),
    )
    assert_rejected(run_validator(wheel), "duplicate directory path")


def test_accepts_ordinary_paths_with_internal_dots_and_spaces(
    tmp_path: Path,
) -> None:
    wheel = make_wheel(
        tmp_path,
        extra_members={"fluxion/data/file name.with.dots.txt": b"x"},
    )
    assert_valid(run_validator(wheel))


def test_accepts_explicit_directory_entries(tmp_path: Path) -> None:
    wheel = make_wheel(
        tmp_path,
        unrecorded_members={
            "fluxion/": b"",
            f"{DIST_INFO}/": b"",
        },
    )
    assert_valid(run_validator(wheel))
