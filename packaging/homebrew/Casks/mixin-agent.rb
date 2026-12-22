# Homebrew cask sketch for Mixin Agent (Rust rewrite).
#
# Living draft: a cask is only installable once this repo is public or a
# token-authenticated tap exists.
# The sha256 stanzas are refreshed per release from SHA256SUMS.
cask "mixin-agent" do
  version "0.1.0"
  sha256 arm:   "<sha256 from SHA256SUMS>",
         x86_64: "<sha256 from SHA256SUMS>"

  on_arm do
    url "https://github.com/GEFNENEN/mixin-agent/releases/download/v#{version}/mixin-agent-#{version}-darwin-arm64.tar.gz"
  end
  on_intel do
    url "https://github.com/GEFNENEN/mixin-agent/releases/download/v#{version}/mixin-agent-#{version}-darwin-x64.tar.gz"
  end

  name "Mixin Agent"
  desc "RLM agent harness"
  homepage "https://github.com/GEFNENEN/mixin-agent"

  livecheck do
    url :url
    regex(/mixin-agent-v?(\d+(?:\.\d+)*)-darwin-arm64\.tar\.gz/i)
  end

  # `binary` symlinks into PATH; the binary resolves its package dir from the
  # real executable path (current_exe follows the symlink), so the bundled
  # prime-agent-runtime/ and skills/ next to it in the caskroom just work.
  binary "mixin-agent"

  zap trash: [
    "~/.mixin-agent", # sessions, subagents, skills, harness state, kernel venvs
  ]
end
