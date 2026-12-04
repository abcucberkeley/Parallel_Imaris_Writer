"""Lists the files of built wheels and checks what the repair step bundled into them.

    python tools/check_wheel.py [--forbid TEXT]... WHEEL...

Run by the Wheels workflow (.github/workflows/wheels.yml) on every wheel it builds; after
build_manylinux_wheels.sh as well. Checked for each wheel, by its platform tag:
  * the extension module, the console script, and the native libraries: libparallelImarisWriter,
    libcppTiff, libcppZarr and the OpenMP runtime (libgomp)
      Linux (auditwheel): in parallel_imaris_writer.libs/, renamed with a hash;
      macOS (delocate): in parallel_imaris_writer/.dylibs/;
      Windows (delvewheel): in parallel_imaris_writer.libs/, renamed with a hash, with MinGW's
      libwinpthread (and libgcc_s_seh where MinGW's libgomp needs it). No DLL may be named
      libcppTiff.dll, libcppZarr.dll, libgomp-1.dll or libwinpthread-1.dll: cpp-tiff's and
      cpp-zarr's wheels ship DLLs of those names, and Windows takes an already loaded DLL of the
      same name for the one a library asks for; delvewheel's record of the repair (the .dist-info's
      DELVEWHEEL file) holds its version line only, "Version: <x>": the repair runs with
      --no-diagnostic, which leaves out its arguments and the folders it searched;
  * the license files: the wheel's .dist-info/licenses/ holds exactly the files setup.py lists
    (license_files: LICENSE, THIRD_PARTY_NOTICES.md and licenses/), each the same as this folder's
    (python/, whose copies the Tests workflow compares with the repository's);
  * no file of the wheel, binary or text, holds a --forbid
    text, such as the folder the wheel was built in or the home folder: searched as given, on
    Windows also with / and \\ swapped, and with every backslash doubled (as a Python repr writes it).
Exits with status 1 when a check fails. Only the standard library is needed.
"""
import argparse
import os
import re
import sys
import zipfile

# The libraries every wheel bundles: (name pattern on Linux, on macOS, on Windows)
LIBRARIES = [
    ('libparallelImarisWriter', r'libparallelImarisWriter-[0-9a-f]+\.so$', r'libparallelImarisWriter\.dylib$',
     r'libparallelImarisWriter-[0-9a-f]+\.dll$'),
    ('libcppTiff', r'libcppTiff-[0-9a-f]+\.so$', r'libcppTiff\.dylib$', r'libcppTiff-[0-9a-f]+\.dll$'),
    ('libcppZarr', r'libcppZarr-[0-9a-f]+\.so$', r'libcppZarr\.dylib$', r'libcppZarr-[0-9a-f]+\.dll$'),
    ('libgomp', r'libgomp-[0-9a-f]+\.so(\.[0-9]+)*$', r'libgomp\.1\.dylib$', r'libgomp-1-[0-9a-f]+\.dll$'),
]
WINDOWS_ONLY = [('libwinpthread', r'libwinpthread-1-[0-9a-f]+\.dll$')]
# DLL names cpp-tiff's and cpp-zarr's Windows wheels use (compared in lower case)
TAKEN_DLL_NAMES = {'libcpptiff.dll', 'libcppzarr.dll', 'libgomp-1.dll', 'libwinpthread-1.dll'}
BINARY_MAGIC = (b'\x7fELF', b'MZ', b'\xcf\xfa\xed\xfe', b'\xce\xfa\xed\xfe', b'\xca\xfe\xba\xbe')
# The folder setup.py is in (python/), which holds the license files the wheels carry
PACKAGE_DIR = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir))


def license_files():
    # setup.py's license_files, as paths relative to PACKAGE_DIR with '/' (as the wheel names them)
    files = ['LICENSE', 'THIRD_PARTY_NOTICES.md']
    for folder, _, names in os.walk(os.path.join(PACKAGE_DIR, 'licenses')):
        files += [os.path.relpath(os.path.join(folder, n), PACKAGE_DIR).replace(os.sep, '/') for n in names]
    return sorted(files)


def platform_of(wheel):
    tag = wheel.rsplit('-', 1)[-1]
    if 'linux' in tag:
        return 'linux'
    if tag.startswith('macosx'):
        return 'macos'
    if tag.startswith('win'):
        return 'windows'
    return None


def check(path, forbid):
    errors = []
    system = platform_of(path)
    print(f'== {path}')
    with zipfile.ZipFile(path) as z:
        infos = z.infolist()
        names = [i.filename for i in infos]
        for i in infos:
            print(f'   {i.file_size:>11,}  {i.filename}')
        if system is None:
            return [f'{path}: no Linux, macOS or Windows platform tag']
        libdir = 'parallel_imaris_writer/.dylibs/' if system == 'macos' else 'parallel_imaris_writer.libs/'
        bundled = [n[len(libdir):] for n in names if n.startswith(libdir) and '/' not in n[len(libdir):]]
        column = {'linux': 1, 'macos': 2, 'windows': 3}[system]
        expected = [(lib[0], lib[column]) for lib in LIBRARIES]
        if system == 'windows':
            expected += WINDOWS_ONLY
        for what, pattern in expected:
            found = [b for b in bundled if re.match(pattern, b)]
            if len(found) == 1:
                print(f'ok    {what}: {libdir}{found[0]}')
            else:
                errors.append(f'{path}: {what}: expected one file matching {libdir}{pattern}, found {found}')
        module = r'parallel_imaris_writer/parallel_imaris_writer\.' + (r'cp3[0-9]+t?-win_amd64\.pyd$' if system == 'windows'
                                                                     else r'cpython-3[0-9]+t?-.*\.so$')
        modules = [n for n in names if re.match(module, n)]
        if len(modules) == 1:
            print(f'ok    extension module: {modules[0]}')
        else:
            errors.append(f'{path}: expected one extension module matching {module}, found {modules}')
        entry_points = [n for n in names if n.endswith('.dist-info/entry_points.txt')]
        if entry_points and 'parallelimariswriter = parallel_imaris_writer.__main__:main' in \
                z.read(entry_points[0]).decode():
            print('ok    console script parallelimariswriter')
        else:
            errors.append(f'{path}: no console script parallelimariswriter in the entry points')
        # The license files, in <name>-<version>.dist-info/licenses/
        prefix = re.compile(r'^[^/]+\.dist-info/licenses/')
        held = sorted(prefix.sub('', n) for n in names if prefix.match(n) and not n.endswith('/'))
        want = license_files()
        if held != want:
            errors.append(f'{path}: .dist-info/licenses/ holds {len(held)} files, expected {len(want)}: missing '
                          f'{sorted(set(want) - set(held))}, not expected {sorted(set(held) - set(want))}')
        differ = []
        for n in names:
            if prefix.match(n) and prefix.sub('', n) in want:
                with open(os.path.join(PACKAGE_DIR, *prefix.sub('', n).split('/')), 'rb') as f:
                    if z.read(n) != f.read():
                        differ.append(n)
        if differ:
            errors.append(f'{path}: license files that differ from {PACKAGE_DIR}\'s: {differ}')
        elif held == want:
            print(f'ok    license files: {len(held)} in .dist-info/licenses/ (LICENSE, THIRD_PARTY_NOTICES.md, '
                  'licenses/), the same as this folder\'s')
        if system == 'windows':
            taken = [n for n in names if n.rsplit('/', 1)[-1].lower() in TAKEN_DLL_NAMES]
            if taken:
                errors.append(f"{path}: DLLs named as cpp-tiff's or cpp-zarr's: {taken}")
            else:
                print("ok    no DLL named as one of cpp-tiff's or cpp-zarr's (" + ', '.join(sorted(TAKEN_DLL_NAMES)) + ')')
            for record in [n for n in names if re.match(r'^[^/]+\.dist-info/DELVEWHEEL$', n)]:
                lines = z.read(record).decode(errors='replace').splitlines()
                if len(lines) == 1 and re.fullmatch(r'Version: \S+', lines[0]):
                    print(f"ok    {record}: delvewheel's version line only ({lines[0]})")
                else:
                    errors.append(f"{path}: {record} holds more than delvewheel's version line (repair with "
                                  f"--no-diagnostic): {lines[:3]}")
            print('       other DLLs: ' + (', '.join(b for b in bundled if not any(re.match(p, b) for _, p in expected))
                                         or 'none'))
        texts = []
        for t in forbid:
            texts.append(t)
            if system == 'windows':
                texts += [t.replace('\\', '/'), t.replace('/', '\\')]
        texts += [t.replace('\\', '\\\\') for t in texts]
        texts = sorted(set(t.encode() for t in texts if t))
        binaries = 0
        for i in infos:
            data = z.read(i)
            binaries += data.startswith(BINARY_MAGIC)
            for t in texts:
                if t in data:
                    errors.append(f"{path}: {i.filename} holds '{t.decode()}' ({data.count(t)} times)")
        if texts:
            print(f'       {len(infos)} files ({binaries} binaries) searched for ' +
                  ', '.join(f"'{t.decode()}'" for t in texts))
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--forbid', action='append', default=[], metavar='TEXT',
                        help='text no file of the wheel may hold (e.g. the build folder); repeatable')
    parser.add_argument('wheels', nargs='+', metavar='WHEEL')
    args = parser.parse_args()
    errors = []
    for w in args.wheels:
        errors += check(w, args.forbid)
    if errors:
        print(f'{len(errors)} FAILED:\n  ' + '\n  '.join(errors))
        sys.exit(1)
    print(f'{len(args.wheels)} wheel(s) checked: OK')


if __name__ == '__main__':
    main()
