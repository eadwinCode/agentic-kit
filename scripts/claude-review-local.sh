#!/usr/bin/env bash
#
# Run the Claude code review on this machine: the same `/code-review` skill
# that CLAUDE.md asks for before a PR, run headless with `claude -p`.
#
# The change is checked out in a throwaway Git worktree, so your own checkout
# (and any uncommitted work in it) is not touched. Only committed work is
# reviewed.
#
# Usage:
#   scripts/claude-review-local.sh [<PR number>] [--ref <git ref>] [--level <level>]
#                                  [--model <model>] [--post] [--dry-run]
#
#   <PR number>      review that PR's pushed head.
#   --ref <ref>      review this local commit or branch instead, against
#                    origin/main. With no PR number and no --ref, HEAD is
#                    reviewed. Use it to check a change before you push it
#                    or open a PR.
#   --level <level>  low, medium (default), high or xhigh. The costlier max
#                    and ultra levels are left out on purpose.
#   --model <model>  the model to review with. Default: your claude default.
#   --post           post the findings as inline comments on the PR (the
#                    skill's --comment), from your GitHub account. Needs a PR
#                    number, and cannot be used with --ref: GitHub has no such
#                    commit to comment on yet.
#   --dry-run        print the prompt and the settings, and run nothing.
#
# Needs git, gh and claude, with gh and claude both signed in.

set -euo pipefail

usage() {
  echo "Usage: scripts/claude-review-local.sh [<PR number>] [--ref <git ref>] [--level low|medium|high|xhigh] [--model <model>] [--post] [--dry-run]" >&2
  exit 2
}

fail() {
  echo "claude-review-local: $*" >&2
  exit 1
}

pr=""
ref=""
level="medium"
model=""
post=false
dry_run=false
while [ $# -gt 0 ]; do
  case "$1" in
    --post) post=true ;;
    --dry-run) dry_run=true ;;
    --ref | --level | --model)
      [ $# -ge 2 ] || usage
      case "$1" in
        --ref) ref="$2" ;;
        --level) level="$2" ;;
        --model) model="$2" ;;
      esac
      shift
      ;;
    -h | --help) usage ;;
    *[!0-9]* | "") usage ;;
    *) pr="$1" ;;
  esac
  shift
done

case "$level" in
  low | medium | high | xhigh) ;;
  *) fail "--level must be low, medium, high or xhigh (got \"$level\")" ;;
esac
if $post && [ -z "$pr" ]; then
  fail "--post needs a PR number"
fi
if $post && [ -n "$ref" ]; then
  fail "--ref cannot be used with --post: the commit is not on GitHub yet"
fi

for tool in git gh claude; do
  command -v "$tool" >/dev/null 2>&1 || fail "$tool is not installed"
done

root="$(git rev-parse --show-toplevel)"
repo="$(cd "$root" && gh repo view --json nameWithOwner --jq .nameWithOwner)"

if [ -n "$pr" ] && [ -z "$ref" ]; then
  # The PR as GitHub has it.
  sha="$(gh pr view "$pr" --repo "$repo" --json headRefOid --jq .headRefOid)"
  base="origin/$(gh pr view "$pr" --repo "$repo" --json baseRefName --jq .baseRefName)"
  target="$pr"
  what="$repo#$pr"
else
  # A local commit. It may not be pushed, so the skill reviews a branch made
  # for it in the worktree, against the base.
  ref="${ref:-HEAD}"
  sha="$(git -C "$root" rev-parse --verify --quiet "$ref^{commit}")" || fail "$ref is not a commit"
  if [ -n "$pr" ]; then
    base="origin/$(gh pr view "$pr" --repo "$repo" --json baseRefName --jq .baseRefName)"
  else
    base="origin/main"
  fi
  branch="claude-review/${sha:0:12}"
  target="$branch"
  what="$ref (${sha:0:9}) against $base"
fi

args="$level"
$post && args="$args --comment"
prompt="/code-review $args $target"

notes="You are running headless on a developer's machine, in a throwaway checkout
of the commit under review (${sha}). Nobody can answer a question, so do not
ask one: finish the review and print the findings. The base to compare with is
$base."
if [ -n "$pr" ] && [ -z "$ref" ]; then
  notes="$notes Read the PR with \`gh pr diff $pr --repo $repo\` and \`gh pr view $pr --repo $repo\`."
else
  notes="$notes Read the change with \`git diff $base...HEAD\` and \`git log $base..HEAD\`."
fi
if ! $post; then
  notes="$notes Do not post anything to GitHub."
fi

# Reading the code and the change, running the checks, and spawning the
# reviewer subagents. Nothing that edits files, commits or pushes.
tools=(
  "Read" "Grep" "Glob" "Agent" "Skill" "ReportFindings"
  "Bash(git diff:*)" "Bash(git log:*)" "Bash(git show:*)" "Bash(git status:*)"
  "Bash(git rev-parse:*)" "Bash(git merge-base:*)" "Bash(git ls-files:*)"
  "Bash(gh pr diff:*)" "Bash(gh pr view:*)"
  "Bash(go test:*)" "Bash(go vet:*)" "Bash(go build:*)" "Bash(gofmt -l:*)"
  "Bash(bun install --frozen-lockfile)" "Bash(bun test:*)" "Bash(bun run typecheck)"
  "Bash(bunx tsc --noEmit)"
)
if [ -n "$pr" ]; then
  tools+=("Bash(gh api repos/$repo/pulls/$pr/comments --paginate)")
fi
if $post; then
  # Covers reading the earlier comments and posting new ones.
  tools+=(
    "Bash(gh api repos/$repo/pulls/$pr/comments:*)"
    "Bash(gh api repos/$repo/pulls/$pr/reviews:*)"
    "Bash(gh pr review $pr:*)"
    "Bash(gh pr comment $pr:*)"
  )
fi

if $dry_run; then
  echo "repo:    $repo"
  echo "review:  $what"
  echo "commit:  $sha"
  echo "base:    $base"
  echo "level:   $level"
  echo "model:   ${model:-claude default}"
  echo "post:    $post"
  echo "prompt:  $prompt"
  echo "notes:"
  printf '%s\n' "$notes" | sed 's/^/  /'
  echo "tools:"
  printf '  %s\n' "${tools[@]}"
  exit 0
fi

git -C "$root" fetch --quiet origin "${base#origin/}"
if [ -n "$pr" ] && [ -z "$ref" ]; then
  git -C "$root" fetch --quiet origin "pull/$pr/head"
fi

# Named for what is reviewed and this script's process id, so a folder left
# behind (or seen while a review runs) says whose run it is.
dir="$(mktemp -d "${TMPDIR:-/tmp}/claude-review-${pr:-local}-$$.XXXXXX")"
cleanup() {
  cd "$root" || true
  # A test run the review started can still be writing here for a moment
  # after claude exits, and a tool can leave read-only files. So: retry, make
  # it writable, and as a last resort delete it and drop git's record of it.
  for _ in 1 2 3 4 5; do
    git -C "$root" worktree remove --force --force "$dir" >/dev/null 2>&1 && break
    chmod -R u+w "$dir" 2>/dev/null || true
    if rm -rf "$dir" 2>/dev/null; then
      git -C "$root" worktree prune >/dev/null 2>&1 || true
      break
    fi
    sleep 2
  done
  if [ -e "$dir" ]; then
    echo "claude-review-local: could not remove the review checkout $dir" >&2
    echo "claude-review-local: remove it with: git worktree remove --force --force $dir" >&2
  fi
  if [ -n "${branch:-}" ]; then
    git -C "$root" branch -D "$branch" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT
# No hooks: this checkout is thrown away when the review ends.
if [ -n "${branch:-}" ]; then
  git -C "$root" -c core.hooksPath=/dev/null worktree add --quiet -b "$branch" "$dir" "$sha"
else
  git -C "$root" -c core.hooksPath=/dev/null worktree add --quiet --detach "$dir" "$sha"
fi

echo "claude-review-local: reviewing $what at ${sha:0:9}, level $level${model:+, model $model}" >&2
cd "$dir"
model_args=()
[ -n "$model" ] && model_args=(--model "$model")
claude -p "$prompt" ${model_args[@]+"${model_args[@]}"} \
  --append-system-prompt "$notes" \
  --allowedTools "${tools[@]}"
