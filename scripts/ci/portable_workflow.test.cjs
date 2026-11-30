const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const { test } = require('node:test');
const workflow = fs.readFileSync('.github/workflows/portable-release.yml', 'utf8').replace(/\r\n/g, '\n');
const platforms = ['linux-portable', 'windows-portable', 'macos-portable', 'macos-intel-portable'];
function job(name) {
  const start = workflow.indexOf(`\n  ${name}:\n`);
  assert.ok(start >= 0, `Missing job ${name}`);
  const rest = workflow.slice(start + 1);
  const next = rest.slice(1).search(/\n  [a-z][\w-]*:\n/);
  return next < 0 ? rest : rest.slice(0, next + 1);
}
function condition(name, overrides = {}) {
  const raw = job(name).match(/^    if: \$\{\{ (.*) \}\}$/m)[1];
  const expression = raw.replace(/needs\.([\w-]+)\./g, 'needs["$1"].');
  return vm.runInNewContext(expression, {
    always: () => true,
    cancelled: () => false,
    startsWith: (text, prefix) => text.startsWith(prefix),
    github: { event_name: 'push', ref_name: 'jvm-sfx-native' },
    inputs: {},
    needs: Object.fromEntries([...platforms, 'regression-gate'].map(p => [p, { result: 'success' }])),
    ...overrides,
  });
}
const manual = { event_name: 'workflow_dispatch', ref_name: 'jvm-sfx-native' };
test('portable release builds verify JHDF5 before packaging on every platform', () => {
  assert.match(workflow, /^  HICT_JHDF5_SOURCE_MODE: "release"$/m);
  assert.match(workflow, /^  HICT_REQUIRE_BUNDLED_JHDF5: "1"$/m);
  assert.doesNotMatch(workflow, /inputs\.jhdf5_source_mode|HICT_USE_MAVEN_JHDF5/);
  for (const platform of platforms) {
    const packaging = job(platform);
    const resolver = platform === 'windows-portable' ? 'resolve_jhdf5_jar.ps1' : 'resolve_jhdf5_jar.sh';
    assert.ok(packaging.includes(resolver), `${platform} must verify the pinned artifacts`);
  }
  const container = fs.readFileSync('scripts/ci/linux_container_build.sh', 'utf8');
  assert.match(container, /^  -e HICT_JHDF5_RELEASE_TAG$/m);
  assert.match(container, /^  -e HICT_REQUIRE_BUNDLED_JHDF5=1$/m);
  assert.match(container, /\.\/gradlew .*verifyBundledJhdf5Payload shadowJar/);
});

test('early publication is a manual boolean, default disabled', () => {
  assert.match(workflow, /publish_before_tests:\n(?:        .*\n)*?        type: boolean\n(?:        .*\n)*?        default: false/);
  assert.ok(condition('prepare-release'));
  for (const result of ['failure', 'cancelled', 'skipped']) {
    const needs = Object.fromEntries([...platforms, 'regression-gate'].map(p => [p, { result: 'success' }]));
    needs['regression-gate'].result = result;
    assert.equal(condition('prepare-release', { needs }), false);
    assert.equal(condition('prepare-release', { needs, github: manual, inputs: { publish_before_tests: false } }), false);
    assert.equal(condition('prepare-release', { needs, github: manual, inputs: { publish_before_tests: true } }), true);
    assert.equal(condition('prepare-release', { needs, inputs: { publish_before_tests: true } }), false);
  }
});
test('no override bypasses a failed, skipped or cancelled platform build', () => {
  for (const platform of platforms) {
    assert.doesNotMatch(job(platform), /^    continue-on-error: true$/m);
    for (const result of ['failure', 'cancelled', 'skipped']) {
      const needs = Object.fromEntries([...platforms, 'regression-gate'].map(p => [p, { result: 'success' }]));
      needs[platform].result = result;
      assert.equal(condition('prepare-release', { needs, github: manual, inputs: { publish_before_tests: true } }), false);
    }
  }
});
test('tests still run with early publication and ordinary publication waits for them', () => {
  assert.match(job('prepare-release'), /      - regression-gate\n/);
  for (const early of [false, true]) {
    const context = { github: manual, inputs: { publish_before_tests: early } };
    assert.equal(condition('regression-gate', context), !early);
    assert.equal(condition('regression-after-early-publication', context), early);
  }
});
test('artifact-only and fix branch safeguards survive early publication', () => {
  assert.equal(condition('prepare-release', { github: manual, inputs: { publish_before_tests: true, publish_target: 'artifacts-only' } }), false);
  assert.equal(condition('prepare-release', { github: { event_name: 'push', ref_name: 'fix/example' } }), false);
});

test('both channels publish versioned assets before refreshing stable links', () => {
  const publish = job('publish-release-assets');
  const prepare = job('prepare-release');
  const branch = prepare.match(/if \[\[ \( "\$\{release_channel\}" == "jvm-sfx-native" \|\| "\$\{release_channel\}" == "main" \) &&([\s\S]+?)\n +elif/)?.[1];
  assert.ok(branch, 'Missing run-specific branch tag selection');
  assert.match(branch, /"\$\{GITHUB_EVENT_NAME\}" == "push" \|\| "\$\{GITHUB_EVENT_NAME\}" == "workflow_dispatch"/);
  assert.match(branch, /if \[\[ "\$\{release_channel\}" == "main" \]\]; then\n +release_tag="v\$\{version\}"\n +else\n +release_tag="\$\{release_channel\}-\$\{version\}"\n +fi\n +versioned_branch_release="true"/);
  assert.match(branch, /"\$\{PUBLISH_TARGET\}" != "release-tag"/);
  assert.match(branch, /-n "\$\{SELECTED_RELEASE_TAG\}" && "\$\{SELECTED_RELEASE_TAG\}" != "\$\{release_tag\}"/);
  assert.match(branch, /exit 1/);
  assert.match(prepare, /"\$\{release_tag\}" == "latest-jvm-sfx-native" \|\| "\$\{release_tag\}" == jvm-sfx-native-\* \|\|\s+"\$\{release_tag\}" == "latest-master" \|\| "\$\{release_tag\}" == main-\*/);
  const ensure = publish.match(/      - name: Ensure the versioned channel tag points to the build\n([\s\S]+?)(?=\n      - name: Publish versioned channel release)/)?.[1];
  assert.ok(ensure, 'Verify the exact tag before handing publication to the release action');
  assert.match(ensure, /needs\.prepare-release\.outputs\.versioned_branch_release == 'true'/);
  assert.match(ensure, /await ensureVersionedTarget\(/);
  const versioned = publish.match(/      - name: Publish versioned channel release\n([\s\S]+?)(?=\n      - name:)/)?.[1];
  assert.ok(versioned, 'Missing versioned branch publication');
  assert.match(versioned, /needs\.prepare-release\.outputs\.versioned_branch_release == 'true'/);
  assert.match(versioned, /python scripts\/ci\/test_publish_versioned_release\.py/);
  assert.match(versioned, /python scripts\/ci\/publish_versioned_release\.py --directory release-dist --notes release-body\.md/);
  assert.doesNotMatch(versioned, /target_commitish:/);
  const verify = publish.match(/      - name: Verify versioned channel assets\n([\s\S]+?)(?=\n      - name: Refresh the channel download links)/)?.[1];
  assert.ok(verify, 'Missing verification of published tag and assets');
  assert.match(verify, /await verifyVersionedTarget\(/);
  assert.match(verify, /await verifyAssets\(.*exact: true/);
  assert.match(publish, /update_branch_release_index\.py/);
  assert.doesNotMatch(publish, /await prune\(|overwrite_files: true/);
});

test('platforms share a computed version and publication checks monotonic ordering', () => {
  const resolve = job('resolve-webui');
  const prepare = job('prepare-release');
  const publish = job('publish-release-assets');
  assert.match(workflow, /group: .*github\.ref_name == 'master' && 'stable-release'/);
  assert.match(workflow, /^  cancel-in-progress: false$/m);
  assert.match(resolve, /fetch-depth: 0/);
  assert.match(resolve, /master\) args\+=\(--channel stable\)/);
  assert.match(resolve, /jvm-sfx-native\) args\+=\(--channel development\)/);
  for (const context of [...platforms.map(job), prepare]) {
    assert.match(context, /HICT_RESOLVED_VERSION: .*needs\.resolve-webui\.outputs\.version/);
    assert.doesNotMatch(context, /set_release_version\.py/);
  }
  const guard = publish.indexOf('--publication-guard');
  assert.ok(guard > publish.indexOf('git fetch --tags'));
  assert.ok(guard < publish.indexOf('Ensure the versioned channel tag points to the build'));
  assert.ok(guard < publish.indexOf('Publish rolling release'));
  assert.match(publish, /startsWith\(needs\.prepare-release\.outputs\.release_tag, 'v'\)/);
});

test('only verified staging and the matching environment can provide signed assets', () => {
  const prepare = job('prepare-release');
  const signing = job('update-manifest');
  const publishing = job('publish-release-assets');
  assert.match(prepare, /actions\/attest-build-provenance@v4/);
  assert.match(prepare, /id-token: write/);
  assert.match(prepare, /attestations: write/);
  assert.match(signing, /environment: .*'main' && 'release-signing' \|\| 'development-signing'/);
  assert.match(signing, /STABLE_SIGNING_KEY: .* == 'main' && secrets\.HICT_UPDATE_SIGNING_KEY \|\| ''/);
  assert.match(signing, /DEVELOPMENT_SIGNING_KEY: .* != 'main' && secrets\.HICT_UPDATE_DEV_SIGNING_KEY \|\| ''/);
  assert.doesNotMatch(signing, /contents: write|gradlew|npm |uses: (?!actions\/)/);
  assert.doesNotMatch(prepare + publishing, /secrets\.(HICT_UPDATE|HICT_RELEASE)/);
  const branch = versioned => ({ result: 'success', outputs: { versioned_branch_release: versioned } });
  const canPublish = (versioned, result) => condition('publish-release-assets', {
    needs: { 'prepare-release': branch(versioned), 'update-manifest': { result } },
  });
  assert.equal(canPublish('true', 'success'), true);
  assert.equal(canPublish('true', 'skipped'), false);
  assert.equal(canPublish('true', 'failure'), false);
  assert.equal(canPublish('false', 'skipped'), true);
});

test('Windows qualification loads native DLLs from each installed package', () => {
  const windows = job('windows-portable');
  const gate = windows.match(/      - name: Exercise both Windows packages with a redirected runtime\n([\s\S]+?)(?=\n      - name:)/)?.[1];
  assert.ok(gate, 'Missing installed Windows package qualification');
  assert.match(gate, /Remove-Item Env:HICT_JHDF5_NATIVES_ARCHIVE/);
  assert.match(gate, /Using installed JHDF5 native library/);
  assert.match(gate, /Expand-Archive -LiteralPath \$zip -DestinationPath \$zipRoot\n +\$launcher = Get-ChildItem -LiteralPath \$zipRoot/);
  assert.match(gate, /check_windows_standard_user\.ps1 .* -ZipLauncher \$launcher\.FullName/);
});

test('native cache source hashes exclude generated Python bytecode', () => {
  const sequence = fs.readFileSync('.github/workflows/sequence-tools.yml', 'utf8');
  assert.match(sequence, /'scripts\/sequence_analysis\/\*\*'/);
  for (const [name, text] of [['portable', workflow], ['sequence', sequence]]) {
    for (const match of text.matchAll(/hashFiles\(([^)]+)\)/g)) {
      if (!/['"](?:scripts\/(?:ci|toolchains|sequence_analysis)|tests\/toolchains)\/\*\*/.test(match[1])) continue;
      for (const exclusion of ['!**/__pycache__/**', '!**/*.pyc', '!**/*.pyo'])
        assert.ok(match[1].includes(`'${exclusion}'`), `${name}: generated bytecode must not salt cache source fingerprints`);
    }
  }
});

test('BLAST and SeqKit/ModDotPlot caches track their own source inputs', () => {
  const sequence = fs.readFileSync('.github/workflows/sequence-tools.yml', 'utf8');
  const selector = sequence.match(/\$\{\{\s*(matrix\.component == 'blast' && hashFiles\([\s\S]*?\))\s*\}\}/);
  assert.ok(selector, 'Missing component-specific cache key');
  const componentKey = component => vm.runInNewContext(selector[1], {
    matrix: { component },
    hashFiles: (...paths) => paths.join('\n'),
    format: (template, value) => template.replace('{0}', value),
  });
  const blast = componentKey('blast');
  const seqkitAndModDotPlot = componentKey('sequence');
  assert.match(blast, /scripts\/toolchains\/\*blast\*/);
  assert.match(blast, /third_party\/blast\/\*\*/);
  assert.doesNotMatch(blast, /sequence_analysis|moddotplot|seqkit|go-1\.25\.5/);
  assert.match(seqkitAndModDotPlot, /scripts\/sequence_analysis\/\*\*/);
  assert.match(seqkitAndModDotPlot, /build_sequence_python_linux\.sh/);
  assert.match(seqkitAndModDotPlot, /third_party\/seqkit\/\*\*/);
  assert.match(seqkitAndModDotPlot, /third_party\/moddotplot\/\*\*/);
  assert.match(seqkitAndModDotPlot, /^go-1\.25\.5-/);
  assert.doesNotMatch(seqkitAndModDotPlot, /blast/);
});

test('compiled caches track platform build inputs independently of package transfer', () => {
  for (const platform of platforms) {
    const packaging = job(platform);
    const processing = packaging.match(/^          key: hict-native-v\d+-.*$/m)?.[0];
    const toolchain = packaging.match(/^          key: toolchain-v\d+-.*$/m)?.[0];
    assert.ok(processing && toolchain, `${platform}: missing compiled cache key`);
    assert.match(processing, /'src\/main\/native\/\*\*'/);
    assert.match(processing, /HICT_NATIVE_OPENMP/);
    assert.match(toolchain, /scripts\/toolchains\/build_/);
    assert.match(toolchain, /steps\.tool-sources\.outputs\.sources/);
    for (const key of [processing, toolchain]) {
      assert.match(key, /steps\.runner-image\.outputs\.identity/);
      assert.doesNotMatch(key, /\.github\/workflows\/portable-release\.yml/);
    }
  }
});

test('Linux Conan cache reuse requires an exact source-built ABI scope', () => {
  const linux = job('linux-portable');
  assert.match(linux, /key: hictk-source-conan-v3-linux-x86_64-.*HICT_LINUX_ABI_MODE.*HICTK_REF.*steps\.tool-sources\.outputs\.sources/);
  const step = linux.match(/      - name: Build hictk in Docker\n([\s\S]*?)(?=\n      - name:)/)[1];
  const expression = step.match(/HICTK_CONAN_BUILD_POLICY: \$\{\{ (.*?) \}\}/)[1];
  for (const hit of ['true', 'false', '', undefined]) {
    const actual = vm.runInNewContext(expression.replace("steps.cache-hictk-conan.outputs.cache-hit", 'cacheHit'), { cacheHit: hit });
    assert.equal(actual, hit === 'true' ? 'missing' : '*');
  }
  assert.match(linux, /run: scripts\/ci\/validate_linux_component.sh hictk/);
});

test('source regression gate starts alongside packaging and publication still waits', () => {
  assert.doesNotMatch(job('regression-gate'), /^    needs:/m);
  assert.match(job('prepare-release'), /      - regression-gate/);
  for (const platform of platforms)
    assert.ok(job('prepare-release').includes(`      - ${platform}`));
  const regression = fs.readFileSync('.github/workflows/java-regressions.yml', 'utf8');
  assert.doesNotMatch(regression, /actions\/download-artifact/, 'Parallel source checks must not consume unfinished package artifacts');
});

test('all portable packages and release provenance share one immutable WebUI revision', () => {
  const resolver = job('resolve-webui');
  assert.match(resolver, /commit: \$\{\{ steps\.pin\.outputs\.commit \}\}/);
  assert.match(resolver, /scripts\/portable\/checkout_webui\.mjs/);
  assert.match(resolver, /git -C "\$\{checkout\}" rev-parse HEAD/);
  for (const platform of platforms) {
    const packaging = job(platform);
    assert.match(packaging, /needs: \[resolve-webui, sequence-tools-[\w-]+\]/);
    assert.match(packaging, /HICT_WEBUI_REF: \$\{\{ needs\.resolve-webui\.outputs\.commit \}\}/);
  }
  const prepare = job('prepare-release');
  assert.match(prepare, /^      - resolve-webui$/m);
  assert.match(prepare, /HICT_WEBUI_REF: \$\{\{ needs\.resolve-webui\.outputs\.commit \}\}/);
});
