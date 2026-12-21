#!/usr/bin/env bash
# Run the receipt scenes against the current index in an isolated repository.
# The normal gate sources the receipt functions in this file.
# The baseline-write scene requires GNU mv, as does the existing write command.
if [ "${1:-}" = --test ]; then
  command -v python3 >/dev/null || { echo 'PREREQUISITE: publication controls require Python 3.' >&2; exit 2; }
  python3 "$(dirname "$0")/check_publication_host.py" || exit $?
  python3 - "$0" "${@:2}" <<'PY'
import json, os, pathlib, re, subprocess, sys, tempfile
source = pathlib.Path(sys.argv[1]).resolve().parent.parent
compact = '--compact' in sys.argv[2:]
permission_bypass = '--permission-bypass' in sys.argv[2:]
selected = set(sys.argv[2:]) - {'--compact', '--permission-bypass'}

def call(args, cwd, **kw):
    return subprocess.run(args, cwd=cwd, check=True, **kw)

def receipt(channel):
    prefix = 'RECEIPT scripts/check_public_surface.sh: '
    rows = [s[len(prefix):] for s in channel.read_text().splitlines() if s.startswith(prefix)] if channel.is_file() else []
    return json.loads(rows[-1]) if rows else None

def complete(r):
    if not isinstance(r, dict): return False
    planned, observed, excluded = (r.get(k, []) for k in ['planned', 'observed', 'excluded'])
    return (r.get('form') == 1 and r.get('producer') == 'scripts/check_public_surface.sh'
            and len(planned) == len(set(planned)) and len(observed) == len(set(observed))
            and len(excluded) == len(set(excluded)) and set(observed).issubset(planned)
            and set(excluded).issubset(planned) and not set(observed).intersection(excluded)
            and r.get('read') == len(observed) and r.get('expected') == len(planned) - len(excluded)
            and r['read'] == r['expected'] and r.get('aborted') is False and r.get('reasons') == [])

with tempfile.TemporaryDirectory(prefix='public-gate-scenes-') as directory:
    root = pathlib.Path(directory)
    repo = root / 'repo'; repo.mkdir()
    tree = subprocess.check_output(['git', 'write-tree'], cwd=source, text=True).strip()
    archive = subprocess.Popen(['git', 'archive', tree], cwd=source, stdout=subprocess.PIPE)
    call(['tar', '-x', '-C', str(repo)], source, stdin=archive.stdout)
    archive.stdout.close()
    if archive.wait() != 0: raise RuntimeError('index archive failed')
    if compact:
        # Keep the real debt-bearing source corpus and its exact baseline. The
        # compact scenes still execute the whole gate against a real index.
        baseline = 'scripts/public-surface-lane-b-baseline.txt'
        keep = {'README.md', 'REFERENCE.md', baseline, 'scripts/public-gate.sh', 'scripts/check_public_surface.sh'}
        keep.update(s.split(' ', 1)[1] for s in (repo / baseline).read_text().splitlines() if s and not s.startswith('#'))
        paths = subprocess.check_output(['git', 'ls-tree', '-rz', '--name-only', tree], cwd=source).decode().split('\0')
        for name in paths:
            if name and name not in keep: (repo / name).unlink()
        print('Compact real-index fixture:', len(keep), 'tracked files', flush=True)
    call(['git', 'init', '-q'], repo)
    call(['git', 'add', '.'], repo)
    call(['git', '-c', 'user.name=Synthetic', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'Synthetic receipt subject'], repo)
    gate = repo / 'scripts/check_public_surface.sh'
    original = gate.read_text()
    helper = repo / 'scripts/public-gate.sh'
    original_helper = helper.read_text()
    subject = 'scan_tree "$PWD"'
    if original.count(subject) != 1: raise RuntimeError('actual scan invocation moved')
    total = 0
    scenes = ['clean-zero-comparison', 'completed-finding', 'stopped-after-finding', 'dropped-tree-read', 'killed-reader', 'short-tree-walk', 'stale-startup', 'helper-mismatch', 'channel-write-failure', 'baseline-write', 'stdout-closes-after-json', 'channel-closes-after-json']
    scenes += ['silent-tr', 'silent-tr-2', 'scratch-ownership', 'scratch-replacement', 'empty-scratch', 'unsafe-parent', 'private-parent'] + ['scratch-interrupt-' + str(i) for i in range(4)]
    for name in scenes:
        if selected and name not in selected: continue
        gate.write_text(original)
        helper.write_text(original_helper)
        planted = repo / 'receipt-scene.txt'
        if planted.exists(): planted.unlink()
        if name == 'completed-finding': planted.write_text('See ' + 'ADR-' + '0' * 4 + '.\n')
        if name in ['stopped-after-finding', 'dropped-tree-read', 'killed-reader']:
            replacement = {'stopped-after-finding': 'echo "FAIL synthetic partial scan"; exit 1', 'dropped-tree-read': ':', 'killed-reader': 'kill -KILL "$$"'}[name]
            line = next(s for s in original.splitlines() if s.startswith(subject))
            gate.write_text(original.replace(line, replacement, 1))
        if name == 'short-tree-walk':
            point = '    scan_files=$((scan_files + 1))'
            assert original.count(point) == 1
            gate.write_text(original.replace(point, point + '\n    if [ "${2:-}" = receipt ]; then echo "synthetic short tree"; break; fi', 1))
        if name == 'empty-scratch':
            helper.write_text(original_helper + r'''
mktemp() {
  if [ "${1:-}" = -d ]; then : > "$public_gate_scene_fault_marker"; return 0; fi
  command mktemp "$@"
}
cd() { [ "${1-unset}" != "" ] || : > "$public_gate_scene_fault_marker.empty-cd"; builtin cd "$@"; }
''')
        if name.startswith('silent-tr'):
            markers = next(s for s in re.findall(r"tr -d ('[^']+')", original) if s.startswith("'*_"))
            helper.write_text(original_helper + r'''
tr() {
  if [ "$#" -eq 2 ] && [ "$1" = -d ] && [ "$2" = @MARKERS@ ]; then
    cat >/dev/null; : > "$public_gate_scene_fault_marker"; return "$public_gate_scene_tool_status"
  fi
  command tr "$@"
}
'''.replace('@MARKERS@', markers))
        if name.startswith('scratch-'):
            helper.write_text(original_helper + r'''
git() {
  if [ "${1:-}" = init ]; then
    [ -d "$PWD" ] || exit 4
    printf '%s\n' "$PWD" >> "$public_gate_scene_dirs"
    if [ "${BASH_LINENO[0]}" = "$public_gate_scene_stop_line" ]; then
      printf '%s\n' "$PWD" > "$public_gate_scene_fault_marker"
      if [ "${public_gate_scene_guard:-no}" != no ]; then
        local probe_dir="$PWD"
        cd ..
        if [ "$public_gate_scene_guard" = replacement ]; then
          mv "$probe_dir" "$public_gate_scene_outside/original"; mkdir "$probe_dir"; echo keep > "$probe_dir/keep"
        else
          rmdir "$probe_dir"; ln -s "$public_gate_scene_outside" "$probe_dir"
        fi
      fi
      trap - EXIT; kill -TERM "$$"; exit 143
    fi
  fi
  command git "$@"
}
''')
        if name in ['stdout-closes-after-json', 'channel-closes-after-json']:
            # The actual successful stdout JSON is the synchronization point.
            # A pipe identifies stdout; the channel append redirects to a file.
            action = 'exec 1>&-'
            if name == 'channel-closes-after-json':
                # A regular-file parent makes the append fail with ENOTDIR,
                # independently of permission bits. Preserve the original log.
                action = r''': > "$NIGHTLY_COMPLETION_FILE.blocked"
        NIGHTLY_COMPLETION_FILE="$NIGHTLY_COMPLETION_FILE.blocked/receipt"
        if { builtin printf 'synthetic append probe\n' >> "$NIGHTLY_COMPLETION_FILE"; } 2>/dev/null; then
          builtin printf '0\n' > "$public_gate_scene_fault_marker"
        else
          builtin printf '%s\n' "$?" > "$public_gate_scene_fault_marker"
        fi'''
            # Model ignored permission changes without claiming UID 0 execution.
            permission_model = '\nchmod() { :; }\n' if permission_bypass else ''
            helper.write_text(original_helper + r'''
printf() {
  builtin printf "$@" || return $?
  if [ "$#" -eq 2 ] && [ -p /dev/fd/1 ]; then
    case "$2" in
      'RECEIPT scripts/check_public_surface.sh: '*\"aborted\":false*)
        public_gate_scene_fault_marker="$NIGHTLY_COMPLETION_FILE.fault-fired"
        : > "$public_gate_scene_fault_marker"
        @ACTION@
        ;;
    esac
  fi
}
'''.replace('@ACTION@', action) + permission_model)
        call(['git', 'add', '-A'], repo)
        call(['bash', '-n', str(gate)], repo)
        channel = root / (name + '.declared')
        if name in ['stale-startup', 'helper-mismatch']:
            seed = {'form': 1, 'producer': 'scripts/check_public_surface.sh', 'planned': ['synthetic'], 'observed': ['synthetic'], 'excluded': [], 'read': 1, 'expected': 1, 'findings': 0, 'aborted': False, 'reasons': []}
            assert complete(seed)
            channel.write_text('RECEIPT scripts/check_public_surface.sh: ' + json.dumps(seed) + '\n')
            changed = gate if name == 'stale-startup' else helper
            changed.write_text(changed.read_text() + '\n')
        if name == 'channel-write-failure': channel.mkdir()
        env = dict(os.environ, NIGHTLY_COMPLETION_FILE=str(channel))
        fault_scene = name.startswith('silent-tr') or name.startswith('scratch-') or name in ['empty-scratch', 'unsafe-parent', 'private-parent']
        if fault_scene:
            scratch = root / (name + '.scratch space'); scratch.mkdir()
            if name in ['unsafe-parent', 'private-parent']:
                scratch.chmod(0o777); root.chmod(0o755 if name == 'unsafe-parent' else 0o700)
                assert scratch.stat().st_mode & 0o1777 == 0o777
                assert root.stat().st_mode & 0o777 == (0o755 if name == 'unsafe-parent' else 0o700)
                pathlib.Path(str(channel) + '.fault-fired').touch()
            env.update(TMPDIR=str(scratch), public_gate_scene_fault_marker=str(channel) + '.fault-fired', public_gate_scene_dirs=str(channel) + '.dirs')
            env['public_gate_scene_tool_status'] = '2' if name == 'silent-tr-2' else '3'
            if name.startswith('scratch-'):
                sites = [i for i, s in enumerate(original.splitlines(), 1) if s.strip() == 'git init -q .']
                assert len(sites) == 4, sites
                env['public_gate_scene_stop_line'] = str(sites[-1 if name in ['scratch-ownership', 'scratch-replacement'] else int(name.rsplit('-', 1)[1])])
                if name in ['scratch-ownership', 'scratch-replacement']:
                    outside = root / (name + '.outside-canary'); outside.mkdir(); (outside / 'keep').write_text('keep')
                    env.update(public_gate_scene_guard='replacement' if name == 'scratch-replacement' else 'yes', public_gate_scene_outside=str(outside))
        env.pop('PUBLIC_SURFACE_BASE_REF', None)
        if name != 'clean-zero-comparison': env['PUBLIC_SURFACE_BASE_REF'] = 'HEAD'
        args = ['bash', str(gate)] + (['--write-baseline'] if name == 'baseline-write' else [])
        if name == 'empty-scratch': before_tree = subprocess.check_output(['git', 'write-tree'], cwd=repo)
        run = subprocess.run(args, cwd=repo, env=env, capture_output=True, text=True, timeout=600)
        root.chmod(0o700)
        r = receipt(channel)
        if fault_scene:
            fault_marker = pathlib.Path(env['public_gate_scene_fault_marker'])
            assert fault_marker.is_file(), ('fault did not fire', name, run.stderr)
            if name == 'unsafe-parent': assert 'REFUSING: unsafe or unavailable scratch directory.' in run.stderr, run.stderr
            if name.startswith('silent-tr'): assert 'REFUSING:' in run.stderr and 'tr ' in run.stderr, ('silent tr failure was not named', run.stderr)
            if name == 'empty-scratch':
                assert not pathlib.Path(str(fault_marker) + '.empty-cd').exists(), 'empty scratch path reached cd'
                assert subprocess.check_output(['git', 'write-tree'], cwd=repo) == before_tree, 'empty scratch output allowed repository writes'
            if name in ['scratch-ownership', 'scratch-replacement']:
                substituted = pathlib.Path(fault_marker.read_text().strip())
                if name == 'scratch-replacement':
                    assert (substituted / 'keep').is_file(), 'replacement directory was removed'
                    assert (substituted / 'keep').read_text() == 'keep\n'
                    prior, current = (outside / 'original').stat(), substituted.stat()
                    assert (prior.st_dev, prior.st_ino) != (current.st_dev, current.st_ino)
                else: assert substituted.is_symlink()
                assert 'REFUSING: unsafe or unavailable scratch directory.' in run.stderr, run.stderr
                assert (outside / 'keep').read_text() == 'keep'
                owned = [pathlib.Path(s) for s in pathlib.Path(env['public_gate_scene_dirs']).read_text().splitlines()]
                assert len(owned) > 1 and all(p.exists() or p.is_symlink() for p in owned)
            else:
                assert not list(scratch.iterdir()), ('scratch directories survived', name, list(scratch.iterdir()))
        if name in ['stdout-closes-after-json', 'channel-closes-after-json']:
            fault_marker = pathlib.Path(str(channel) + '.fault-fired')
            assert fault_marker.is_file(), ('finalization fault did not fire', name, run.stderr)
            if name == 'channel-closes-after-json':
                append_status = int(fault_marker.read_text().strip())
                assert append_status != 0, ('channel append fault did not fire', name, run.returncode)
                print('Observed channel append failure:', append_status, flush=True)
            assert run.returncode == 2, (name, run.returncode, run.stderr)
        if name in ['clean-zero-comparison', 'completed-finding', 'baseline-write', 'private-parent']:
            assert complete(r), (name, run.returncode, r, run.stdout[-1000:], run.stderr[-1000:])
            assert run.returncode == (1 if name == 'completed-finding' else 0), (name, run.returncode)
            assert r['findings'] == (1 if name == 'completed-finding' else 0), (name, r)
            assert not any(s.startswith('INCOMPLETE ') for s in channel.read_text().splitlines()), channel.read_text()
            if name == 'clean-zero-comparison': assert 'target-check' in r['excluded'], r
            if name == 'baseline-write': assert 'baseline-write' in r['observed'] and set(r['excluded']) == {'baseline-check', 'target-check'}, r
        else:
            assert not complete(r), (name, r)
            assert run.returncode != 0, (name, run.returncode)
            if name == 'stopped-after-finding': assert 'FAIL synthetic partial scan' in run.stdout
            if name == 'short-tree-walk': assert 'synthetic short tree' in run.stdout
            if name == 'helper-mismatch': assert 'receipt helper differs from the index' in run.stderr
            if name == 'stale-startup': assert 'this script' in run.stderr
            if name == 'channel-write-failure': assert run.returncode == 2
        total += 1
        print('PASS', name, 'exit', run.returncode, 'receipt', r, flush=True)
    assert total > 0, 'no scene selected'
    print('PASS', total, 'receipt scenes', flush=True)
PY
  exit $?
fi

# Each caller allocates a fresh declaration channel and reads the last receipt.
# IDs describe checks, never input paths. A start record stays aborted if the
# process is killed; only the final, fully observed plan can replace it.
public_gate_init() {
  public_gate_plan=(audit roster self-test tree baseline-check target-check baseline-write)
  public_gate_states=(pending pending pending pending pending pending pending)
  public_gate_findings=0
  public_gate_status=0
  public_gate_ready=yes
  public_gate_emit true no
}

public_gate_record() {
  local i
  for ((i=0; i<${#public_gate_plan[@]}; i++)); do
    if [ "${public_gate_plan[$i]}" = "$1" ] && [ "${public_gate_states[$i]}" = pending ]; then
      public_gate_states[$i]="$2"
      return 0
    fi
  done
  echo 'REFUSING: invalid or repeated receipt observation.' >&2
  exit 2
}

public_gate_observe() { public_gate_record "$1" observed; }
public_gate_exclude() { public_gate_record "$1" excluded; }
public_gate_finding() {
  public_gate_findings=$((public_gate_findings + 1))
  public_gate_status=1
}

public_gate_counts() {
  local state
  public_gate_read=0
  public_gate_expected=${#public_gate_plan[@]}
  for state in "${public_gate_states[@]}"; do
    case "$state" in
      observed) public_gate_read=$((public_gate_read + 1)) ;;
      excluded) public_gate_expected=$((public_gate_expected - 1)) ;;
    esac
  done
}

public_gate_array() {
  local i comma=
  printf '['
  for ((i=0; i<${#public_gate_plan[@]}; i++)); do
    if [ "$1" = planned ] || [ "${public_gate_states[$i]}" = "$1" ]; then
      printf '%s"%s"' "$comma" "${public_gate_plan[$i]}"
      comma=,
    fi
  done
  printf ']'
}

public_gate_emit() {
  local line declaration
  public_gate_counts
  # All serialized strings come from the fixed plan above; input text and
  # environment values never enter this record.
  line="$(printf 'RECEIPT scripts/check_public_surface.sh: {"form":1,"producer":"scripts/check_public_surface.sh","planned":';
    public_gate_array planned
    printf ',"observed":'; public_gate_array observed
    printf ',"excluded":'; public_gate_array excluded
    printf ',"read":%d,"expected":%d,"findings":%d,"aborted":%s,"reasons":' \
      "$public_gate_read" "$public_gate_expected" "$public_gate_findings" "$1"
    if [ "$1" = true ]; then printf '["reading-stopped"]'; else printf '[]'; fi
    printf '}')" || return 2
  local receipt_line="$line"
  if [ "$2" = yes ]; then
    printf '%s\n' "$line" || return 2
    declaration=COMPLETE
    [ "$1" = false ] || declaration=INCOMPLETE
    line="$declaration scripts/check_public_surface.sh: read $public_gate_read of expected $public_gate_expected units; findings $public_gate_findings"
    printf '%s\n' "$line" || return 2
    if [ -n "${NIGHTLY_COMPLETION_FILE:-}" ]; then
      printf '%s\n' "$line" >> "$NIGHTLY_COMPLETION_FILE" || return 2
    fi
  fi
  # Commit the channel receipt only after every other required write succeeds.
  # A later output failure must leave the initial aborted record authoritative.
  if [ -n "${NIGHTLY_COMPLETION_FILE:-}" ]; then
    printf '%s\n' "$receipt_line" >> "$NIGHTLY_COMPLETION_FILE" || return 2
  fi
}

public_gate_finish() {
  local aborted=true
  public_gate_counts
  if [ "${gate_finished:-no}" = yes ] && [ "$1" -eq "$public_gate_status" ] \
     && [ "$public_gate_read" -eq "$public_gate_expected" ]; then
    aborted=false
  fi
  public_gate_emit "$aborted" yes || return 2
  [ "$aborted" = false ] || return 2
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  exec bash "$(dirname "$0")/check_public_surface.sh" "$@"
fi
