#!/usr/bin/env python3
"""Build pinned native tools in a fresh directory; publish only after smoke tests.

Use Python 3.12 and Go 1.25.5. Linux release builds MUST run in manylinux2014;
host builds are explicitly marked as development builds. No existing payload or
source file is overwritten. Dependencies and their licence texts are inventoried.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[2]
MOD = '1616ae94f5b7e22190a8eb50b6df2e3798a18d0b'
SEQ = 'd13b5fa388cc869de05abe1bdb07980eef5efb4e'


def run(args, **kwargs):
    print('+', ' '.join(map(str, args)), flush=True)
    # Go emits UTF-8 JSON even when Windows' process locale is cp1252.
    if kwargs.get('text'):
        kwargs.setdefault('encoding', 'utf-8')
    return subprocess.run(list(map(str, args)), check=True, **kwargs)


def digest(path):
    with open(path, 'rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def macos_target():
    target = os.environ.get('MACOSX_DEPLOYMENT_TARGET', os.environ.get('MACOS_DEPLOYMENT_TARGET', '12.0'))
    if not re.fullmatch(r'\d+\.\d+(?:\.\d+)?', target) or int(target.split('.')[0]) < 12:
        raise ValueError('HiCT requires a macOS deployment target of 12.0 or newer')
    if os.environ.get('MACOS_DEPLOYMENT_TARGET', target) != target:
        raise ValueError('Conflicting macOS deployment targets')
    return target


def build_manylinux_pillow(py, work, docs, notices, requirements):
    # Upstream Pillow 13 wheels require glibc 2.27 on Linux. Build the pinned
    # source against glibc 2.17 with its JPEG implementation linked statically.
    sources = {
        'pillow-13.0.0.tar.gz': {
            'url': 'https://files.pythonhosted.org/packages/ce/a4/9cc30690a394a8305e8be4c9036aa16d0dfddadd09079860b582f562496d/pillow-13.0.0.tar.gz',
            'sha256': 'cdcd1ba258178f7356d74170c9a81ba4eab6a5d55748bc402a5a2a6fe6be3510',
        },
        'libjpeg-turbo-3.2.1.tar.gz': {
            'url': 'https://github.com/libjpeg-turbo/libjpeg-turbo/releases/download/3.2.1/libjpeg-turbo-3.2.1.tar.gz',
            'sha256': 'c27ad72a68da151177929aa969ae773a2da5ac2af9ce946079314fdac8cece7f',
        },
    }
    for name, source in sources.items():
        target = work / name
        with urlopen(source['url'], timeout=120) as stream, target.open('wb') as out:
            shutil.copyfileobj(stream, out)
        if digest(target) != source['sha256']:
            raise RuntimeError('Source checksum mismatch: ' + name)

    jpeg_source = work / 'libjpeg-turbo-3.2.1'
    with tarfile.open(str(jpeg_source) + '.tar.gz') as archive:
        archive.extractall(work, filter='data')
    jpeg_build, jpeg_install = work / 'jpeg-build', work / 'jpeg-install'
    run(['cmake', '-S', jpeg_source, '-B', jpeg_build, '-DCMAKE_BUILD_TYPE=Release',
         f'-DCMAKE_INSTALL_PREFIX={jpeg_install}', '-DCMAKE_INSTALL_LIBDIR=lib',
         '-DCMAKE_POSITION_INDEPENDENT_CODE=ON', '-DENABLE_SHARED=OFF',
         '-DWITH_SIMD=OFF', '-DWITH_TOOLS=OFF', '-DWITH_TESTS=OFF', '-DWITH_TURBOJPEG=OFF'])
    jobs = str(min(os.cpu_count() or 1, 4))
    run(['cmake', '--build', jpeg_build, '--parallel', jobs, '--target', 'install'])
    jpeg_notices = notices / 'libjpeg-turbo'
    jpeg_notices.mkdir()
    for name in ('LICENSE.md', 'README.ijg'):
        shutil.copy2(jpeg_source / name, jpeg_notices / name)

    run([py, '-m', 'pip', 'install', '--report', docs / 'pillow-build-install.json',
         '-c', requirements, 'setuptools', 'pybind11'])
    wheelhouse = work / 'manylinux-wheels'
    # The standalone CPython was built with LLVM. Use the container archiver
    # for Pillow's internal static library, as for the C and C++ compiler.
    env = dict(os.environ, AR='ar', JPEG_ROOT=str(jpeg_install), MAX_CONCURRENCY=jobs)
    run([py, '-m', 'pip', 'wheel', '--no-build-isolation', '--no-deps',
         '--wheel-dir', wheelhouse, work / 'pillow-13.0.0.tar.gz'], env=env)
    (docs / 'pillow-native-sources.json').write_text(json.dumps(sources, indent=2) + '\n', encoding='utf-8')
    wheels = list(wheelhouse.glob('pillow-*.whl'))
    if len(wheels) != 1:
        raise RuntimeError('Expected one locally built Pillow wheel')
    return wheels[0]


def build_macos_scipy(py, work, docs, target):
    """Try a source wheel that links the Fortran and OpenBLAS libraries statically."""
    try:
        fortran = next((path for name in ('gfortran', 'gfortran-15', 'gfortran-14', 'gfortran-13')
                        if (path := shutil.which(name))), None)
        if not fortran or not shutil.which('pkg-config'):
            raise RuntimeError('A Fortran compiler and pkg-config are required for the source build')
        libs = run(['pkg-config', '--variable=libdir', 'openblas'], text=True, capture_output=True).stdout.strip()
        openblas = Path(libs) / 'libopenblas.a'
        fortran_runtime = Path(run([fortran, '-print-file-name=libgfortran.a'],
                                   text=True, capture_output=True).stdout.strip())
        if not libs or not openblas.is_file() or not fortran_runtime.is_absolute() or not fortran_runtime.is_file():
            raise RuntimeError('Static OpenBLAS and libgfortran are required for the source build')
        build = work / 'scipy-source'
        build.mkdir()
        archives = [openblas, fortran_runtime]
        quadmath = Path(run([fortran, '-print-file-name=libquadmath.a'],
                            text=True, capture_output=True).stdout.strip())
        if quadmath.is_absolute() and quadmath.is_file():
            archives.append(quadmath)
        (build / 'openblas.pc').write_text(
            'Name: OpenBLAS\nDescription: Static OpenBLAS for the HiCT SciPy wheel\nVersion: 0.3\n'
            f'Cflags: -I{Path(libs).parent / "include"}\n'
            f'Libs: {" ".join(map(str, archives))}\n', encoding='utf-8')
        env = dict(os.environ, FC=fortran, MACOSX_DEPLOYMENT_TARGET=target,
                   PKG_CONFIG_PATH=str(build) + os.pathsep + os.environ.get('PKG_CONFIG_PATH', ''))
        run([py, '-m', 'pip', 'wheel', '--no-deps', '--no-binary=scipy', '--wheel-dir', build,
             '--config-settings=setup-args=-Dblas=openblas',
             '--config-settings=setup-args=-Dlapack=openblas',
             '--config-settings=setup-args=-Dfortran_link_args=-static-libgfortran',
             'scipy==1.14.1'], env=env, timeout=900)
        wheels = list(build.glob('scipy-*.whl'))
        if len(wheels) != 1:
            raise RuntimeError('Expected one SciPy wheel from the source build')
        run([sys.executable, ROOT / 'scripts/ci/check_macos_compatibility.py', build,
             '--target', target, '--arch', platform.machine(),
             '--report', docs / 'scipy-source-audit.json'])
        return wheels[0]
    except (OSError, subprocess.SubprocessError, RuntimeError) as error:
        # The macOS release still passes the full bundle audit with only
        # the explicitly scoped ModDotPlot exception when no wheel qualifies.
        (docs / 'scipy-source-build-unavailable.txt').write_text(str(error) + '\n', encoding='utf-8')
        print(f'SciPy 12.0 source build unavailable: {error}', flush=True)
        return None


def install_requirements(py, work, docs, notices, manylinux):
    requirements = ROOT / 'scripts/sequence_analysis/requirements-build.txt'
    options = []
    moddotplot_minimum = None
    if manylinux:
        options = [build_manylinux_pillow(py, work, docs, notices, requirements)]
    elif sys.platform == 'darwin':
        target = macos_target()
        os.environ['MACOSX_DEPLOYMENT_TARGET'] = target
        # pip expands this macOS platform into compatible older/universal tags.
        # Download first: direct host installation can select macOS 14+ wheels
        # even when the native compiler's deployment target is set to 12.
        wheelhouse = work / 'macos-wheels'
        machine = platform.machine()
        platform_tag = 'macosx_' + '_'.join(target.split('.')[:2]) + '_' + machine
        run([py, '-m', 'pip', 'download', '--only-binary=:all:', '--platform', platform_tag,
             '--dest', wheelhouse, '-r', requirements])
        options = ['--no-index', '--find-links', wheelhouse]
        if machine == 'arm64' and tuple(map(int, target.split('.')[:2])) < (12, 3):
            source_wheel = build_macos_scipy(py, work, docs, target)
            if source_wheel:
                for wheel in wheelhouse.glob('scipy-*.whl'):
                    wheel.unlink()
                options.append(source_wheel)
            else:
                moddotplot_minimum = '12.3'
    run([py, '-m', 'pip', 'install', *options, '--report', docs / 'python-install.json',
         '-r', requirements])
    return moddotplot_minimum


def checkout(url, commit, target, local=None):
    run(['git', 'clone', '--no-checkout', local or url, target])
    run(['git', 'checkout', '--detach', commit], cwd=target)
    actual = run(['git', 'rev-parse', 'HEAD'], cwd=target, capture_output=True, text=True).stdout.strip()
    if actual != commit:
        raise RuntimeError('Unexpected source revision')


def json_sequence(text):
    decoder = json.JSONDecoder()
    while text.strip():
        text = text.lstrip()
        item, end = decoder.raw_decode(text)
        yield item
        text = text[end:]


def copy_go_notices(source, dest, env):
    run(['go', 'mod', 'download'], cwd=source, env=env)
    # The module graph also contains unused/test-only modules with no extracted
    # directory. Inventory the modules that actually supply linked packages.
    packages = json_sequence(run(['go', 'list', '-deps', '-json', './seqkit'], cwd=source,
                                 env=env, capture_output=True, text=True).stdout)
    modules = {p['Module']['Path']: p['Module'] for p in packages if 'Module' in p}.values()
    records = []
    for module in modules:
        if module.get('Main'):
            continue
        info = module.get('Replace', module)
        folder = Path(info['Dir'])
        notices = [p for p in folder.rglob('*') if p.is_file() and
                   any(term in part.lower() for part in p.relative_to(folder).parts
                       for term in ('license', 'licence', 'copying', 'notice', 'copyright', 'authors'))]
        if not any(any(term in p.name.lower() for term in ('license', 'licence', 'copying')) for p in notices):
            raise RuntimeError('Missing dependency licence: ' + info['Path'])
        target = dest / (info['Path'].replace('/', '_') + '@' + info['Version'])
        for path in notices:
            out = target / path.relative_to(folder)
            out.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, out)
        records.append({k: info.get(k) for k in ('Path', 'Version', 'Sum', 'GoModSum')})
    return records


def audit_payload(payload, docs, manylinux, suffix='', moddotplot_minimum=None):
    if sys.platform == 'darwin':
        run([sys.executable, ROOT / 'scripts/ci/check_macos_compatibility.py', payload,
             '--target', macos_target(), '--arch', platform.machine(),
             '--report', docs / ('macos-compatibility' + suffix + '.json'),
             *(['--allow-moddotplot-macos-12-3'] if moddotplot_minimum == '12.3' else [])])
    if manylinux:
        abi = {}
        for file in payload.rglob('*'):
            if not file.is_file():
                continue
            with file.open('rb') as stream:
                if stream.read(4) != b'\x7fELF':
                    continue
            info = run(['readelf', '--version-info', file], capture_output=True, text=True).stdout
            versions = {tuple(map(int, v.split('.'))) for v in re.findall(r'GLIBC_(\d+(?:\.\d+)+)', info)}
            maximum = max(versions, default=(0,))
            if maximum > (2, 17):
                raise RuntimeError(f'{file} requires GLIBC {maximum}, newer than manylinux2014')
            abi[str(file.relative_to(payload))] = '.'.join(map(str, maximum))
        (docs / ('glibc-abi' + suffix + '.json')).write_text(json.dumps(abi, indent=2))


def publish_payload(payload, output, manifest):
    # copytree materializes framework directory symlinks on macOS. Inventory
    # the delivered tree, including those expanded files, rather than its source.
    output.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(payload, output)
    files = sorted(p.relative_to(output).as_posix() for p in output.rglob('*') if p.is_file())
    manifest.update(files=files, sha256={name: digest(output / name) for name in files})
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--component', choices=('all', 'sequence', 'blast'), default='all')
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--work', type=Path)
    parser.add_argument('--seqkit-source')
    parser.add_argument('--moddotplot-source')
    parser.add_argument('--manylinux2014', action='store_true')
    args = parser.parse_args()
    if sys.version_info[:2] != (3, 12):
        parser.error('Build with Python 3.12')
    if args.output.exists():
        parser.error('Use a new output directory; existing artifacts are preserved')
    if args.manylinux2014 and not Path('/etc/os-release').read_text().find('CentOS') >= 0:
        # manylinux2014 currently uses CentOS 7; fail rather than mislabel Ubuntu.
        parser.error('--manylinux2014 requires the manylinux2014 container')
    if args.manylinux2014:
        # The standalone interpreter was built with clang; compile extensions
        # with the compiler supplied by manylinux, not that build-host setting.
        os.environ['CC'] = 'gcc'
        os.environ['CXX'] = 'g++'
    work = args.work or Path(tempfile.mkdtemp(prefix='hict-sequence-build-'))
    work = work.resolve()
    if args.work:
        work.mkdir(parents=True, exist_ok=False)
    payload = work / 'payload'
    (payload / 'bin').mkdir(parents=True)
    docs = payload / 'share/doc/sequence-analysis'
    docs.mkdir(parents=True)
    notices = payload / 'share/licenses/sequence-analysis'
    notices.mkdir(parents=True)
    if args.component == 'blast':
        from add_blast import add_blast
        command = add_blast(payload, work, args.manylinux2014)
        if not command:
            raise RuntimeError('BLAST is required for this platform')
        audit_payload(payload, docs, args.manylinux2014, '-blast')
        manifest = dict(platform=sys.platform, commands={'blastn': command},
                        notices=['NCBI BLAST+ 2.16.0: public-domain NCBI code with bundled third-party notices; local searches only.'],
                        citations=['Camacho C et al. BMC Bioinformatics 2009;10:421. doi:10.1186/1471-2105-10-421.'])
        publish_payload(payload, args.output, manifest)
        return
    seq, mod = work / 'seqkit', work / 'moddotplot'
    checkout('https://github.com/shenwei356/seqkit.git', SEQ, seq, args.seqkit_source)
    checkout('https://github.com/marbl/ModDotPlot.git', MOD, mod, args.moddotplot_source)
    goenv = dict(os.environ, CGO_ENABLED='0', GOAMD64='v1', GOTOOLCHAIN='go1.25.5')
    go_version = run(['go', 'version'], env=goenv, capture_output=True, text=True).stdout.strip()
    suffix = '.exe' if os.name == 'nt' else ''
    seqbin = payload / ('bin/seqkit' + suffix)
    run(['go', 'build', '-trimpath', '-buildvcs=true', '-o', seqbin, './seqkit'], cwd=seq, env=goenv)
    modules = copy_go_notices(seq, notices / 'go-modules', goenv)
    goroot = Path(run(['go', 'env', 'GOROOT'], env=goenv, capture_output=True, text=True).stdout.strip())
    for name in ('LICENSE', 'PATENTS'):
        if (goroot / name).is_file():
            shutil.copy2(goroot / name, notices / ('Go-' + name))
    (notices / 'FreeType-attribution.txt').write_text(
        'Freetype-Go is redistributed under the FreeType License (FTL) option. '
        'Portions of this software are copyright The FreeType Project (www.freetype.org). All rights reserved. '
        'See go-modules/github.com_golang_freetype*/licenses/ftl.txt.\n')
    for name in ('seqkit', 'moddotplot'):
        shutil.copytree(ROOT / 'third_party' / name, notices / name)
    run([sys.executable, '-m', 'venv', work / 'venv'])
    py = work / ('venv/Scripts/python.exe' if os.name == 'nt' else 'venv/bin/python')
    # pip records archive hashes and exact origins for every resolved wheel.
    moddotplot_minimum = install_requirements(py, work, docs, notices, args.manylinux2014)
    run([py, '-m', 'pip', 'install', '--no-deps', '--no-build-isolation',
         '--report', docs / 'moddotplot-install.json', mod])
    # Capture installed distribution notices, including bundled native libraries.
    collect = r'''
import importlib.metadata as im,json,pathlib,shutil,sys
out=pathlib.Path(sys.argv[1]); records=[]
for dist in im.distributions():
 name=dist.metadata['Name']; copied=[]
 for f in dist.files or []:
  if any(part.lower().startswith(('license','licence','copying','notice','copyright','authors')) for part in f.parts):
   src=pathlib.Path(dist.locate_file(f))
   if src.is_file():
    # Dist metadata paths cannot escape their own notice directory.
    target=out/name/pathlib.Path(*[p for p in f.parts if p not in ('.','..')]);target.parent.mkdir(parents=True,exist_ok=True)
    shutil.copy2(src,target);copied.append(str(target.relative_to(out)))
 if not copied: raise SystemExit('No licence notice found for '+name)
 records.append(dict(name=name,version=dist.version,license=dist.metadata.get('License-Expression',dist.metadata.get('License')),notices=copied))
(out/'inventory.json').write_text(json.dumps(records,indent=2))
'''
    run([py, '-c', collect, notices / 'python'])
    # CPython itself is embedded by PyInstaller; include its complete PSF notices.
    runtime_source = Path(sys.base_prefix) / 'hict-runtime-source.txt'
    if runtime_source.is_file():
        shutil.copy2(runtime_source, docs / 'shared-python-source.txt')
    license_text = run([py, '-c', 'import sys; print(sys.copyright)'], capture_output=True, text=True).stdout
    (notices / 'CPython-copyright.txt').write_text(license_text)
    candidates = [Path(sys.base_prefix) / p for p in ('LICENSE.txt', 'LICENSE', 'lib/python3.12/LICENSE.txt', 'share/doc/python3.12/LICENSE')]
    cpython_license = next((p for p in candidates if p.is_file()), None)
    if cpython_license:
        shutil.copy2(cpython_license, notices / 'CPython-LICENSE.txt')
    else:
        url = f'https://raw.githubusercontent.com/python/cpython/v{platform.python_version()}/LICENSE'
        with urlopen(url, timeout=60) as stream:
            (notices / 'CPython-LICENSE.txt').write_bytes(stream.read())
    run([py, '-m', 'PyInstaller', '--noconfirm', '--onedir', '--name', 'hict-moddotplot',
         '--distpath', payload / 'bin', '--workpath', work / 'pyinstaller', '--specpath', work,
         '--hidden-import', 'moddotplot._nthash', '--collect-data', 'moddotplot',
         '--exclude-module', 'matplotlib', '--exclude-module', 'IPython', '--exclude-module', 'pytest',
         ROOT / 'scripts/sequence_analysis/hict_moddotplot.py'])
    adapter = 'bin/hict-moddotplot/hict-moddotplot' + suffix
    run([py, '-m', 'PyInstaller', '--noconfirm', '--onedir', '--name', 'moddotplot',
         '--distpath', payload / 'bin', '--workpath', work / 'pyinstaller-upstream', '--specpath', work,
         '--hidden-import', 'moddotplot._nthash', '--collect-data', 'moddotplot', '--collect-all', 'matplotlib',
         ROOT / 'scripts/sequence_analysis/upstream_moddotplot.py'])
    upstream_cli = 'bin/moddotplot/moddotplot' + suffix
    run([py, ROOT / 'scripts/sequence_analysis/smoke_tools.py', '--seqkit', seqbin,
         '--moddotplot', payload / upstream_cli, '--adapter', payload / adapter,
         '--output', docs / 'smoke-test.json'])
    from add_blast import add_blast
    blast_command = add_blast(payload, work, args.manylinux2014) if args.component == 'all' else None
    audit_payload(payload, docs, args.manylinux2014, moddotplot_minimum=moddotplot_minimum)
    info = dict(schema='hict-sequence-tools-v1', seqkitCommit=SEQ, moddotplotCommit=MOD,
                python=platform.python_version(), go=go_version, platform=platform.platform(),
                linuxAbi='manylinux2014' if args.manylinux2014 else 'host-development' if sys.platform == 'linux' else None,
                cpuPolicy='baseline; CGO_DISABLED Go runtime and upstream ntHash kernel; no artificial AVX variants',
                goModules=modules)
    (docs / 'build-info.json').write_text(json.dumps(info, indent=2))
    manifest = dict(platform=sys.platform, commands={'seqkit': 'bin/seqkit' + suffix,
                    'moddotplot': upstream_cli, 'hict-moddotplot': adapter},
                    notices=['SeqKit (MIT) and ModDotPlot/ntHash (MIT), with third-party notices under share/licenses/sequence-analysis.',
                             'Includes the upstream ModDotPlot plotting CLI and HiCT computational adapter as distinct commands.'],
                    citations=['Sweeten AP et al. Bioinformatics 2024;40(8):btae493. doi:10.1093/bioinformatics/btae493.',
                               'Shen W et al. iMeta 2024:e191. doi:10.1002/imt2.191.'])
    if moddotplot_minimum:
        manifest['macosModDotPlotMinimum'] = moddotplot_minimum
    if blast_command:
        manifest['commands']['blastn'] = blast_command
        manifest['notices'].append('NCBI BLAST+ 2.16.0: public-domain NCBI code with bundled third-party notices; local searches only. Native payload for this platform.')
        manifest['citations'].append('Camacho C et al. BMC Bioinformatics 2009;10:421. doi:10.1186/1471-2105-10-421.')
    publish_payload(payload, args.output, manifest)
    print('Verified sequence payload:', args.output, flush=True)


if __name__ == '__main__':
    main()
