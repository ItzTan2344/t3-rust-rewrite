// Writes rust/repoidentity-rs/inputs.jsonl: scripted git/ssh worlds for the resolver unit (ADR-023).
// Usage from the repo root: rust/.node26/node.exe rust/scripts/gen-repoidentity-worlds.mjs rust/repoidentity-rs/inputs.jsonl
import fs from "node:fs";
const k = (...a) => JSON.stringify(a);
const CFG = ["config", "--get-regexp", "^remote\\..*\\.(url|gh-resolved)$"];
const lines = [];
const add = (cwd, world) => lines.push({ fn: "resolveRepositoryIdentity", args: [cwd, world] });
const remotesV = (pairs, eol = "\n") =>
  pairs.map(([n, u, extra = ""]) => `${n}\t${u} (fetch)${extra}${eol}${n}\t${u} (push)${eol}`).join("");
// A checkout at `root` whose `remote -v` and config answers are given.
const checkout = (cwd, root, remote, config, extra = {}) => {
  const p = {
    [k("git", "-C", cwd, "rev-parse", "--show-toplevel")]: { stdout: `${root}\n` },
    [k("git", "-C", root, "remote", "-v")]: remote,
    [k("git", "-C", root, ...CFG)]: config,
    ...extra,
  };
  add(cwd, { processes: p });
};
const remoteSets = [
  [["origin", "git@github.com:T3Tools/t3code.git"]],
  [["origin", "https://github.com/T3Tools/t3code"]],
  [["origin", "https://user:token@github.com/o/r.git"]],
  [["origin", "git@github.com:me/fork.git"], ["upstream", "git@github.com:org/proj.git"]],
  [["fork", "git@github.com:me/r.git"], ["alpha", "git@gitlab.com:g/r.git"], ["Zed", "https://bitbucket.org/t/r"]],
  [["ä", "git@github.com:a/b.git"], ["b", "git@github.com:c/d.git"]],
  [["a", "git@github.com:a/b.git"], ["A", "git@github.com:c/d.git"]],
  [["origin", "/local/path/repo.git"]],
  [["origin", "file:///srv/repo.git"]],
  [["origin", "C:\\repos\\r"]],
  [["origin", "../sibling"], ["mirror", "git@gitlab.com:g/s/p.git"]],
  [["origin", "gb-local=."]],
  [["origin", "git@ssh.dev.azure.com:v3/org/proj/repo"]],
  [["origin", "https://org@dev.azure.com/org/proj/_git/repo"]],
  [["origin", "git@altssh.bitbucket.org:team/repo.git"]],
  [["origin", "ssh://git@altssh.gitlab.com:443/g/p.git"]],
  [["origin", "https://source.tanstack.com/@owner/name.git"]],
  [["origin", "git@origin.cursor.com:o/r.git"]],
  [["origin", "https://codeberg.org/o/r.git"]],
  [["origin", "https://git.example.com/o/r.git"]],
  [["origin", "https://github.com/o/r.git"], ["upstream", "https://github.com/o/r.git"]],
  [["origin", "https://github.com/O/R.git"], ["upstream", "git@github.com:o/r.git"]],
  [["origin", "https://github.com/o/r%20x.git"]],
  [["origin", "https://github.com/o/a%20(b)"]],
  [["origin", "persistent-https::https://u:p@github.com/o/r"]],
  [["origin", "git@github.com:o/r.git", " [blob:none]"]],
  [["origin", "ssh://git@github.com:22/o/r.git"]],
  [["origin", "git@github.com:o"]],
  [["origin", "https://github.com"]],
  [["weird name", "git@github.com:o/r.git"]],
  [["origin", "https://h/a (b)/c.git"]],
  [["origin", "git@github.com:o/r.git"], ["origin", "git@github.com:other/x.git"]],
  [],
];
for (const set of remoteSets) {
  checkout("/r", "/r", { stdout: remotesV(set) }, { code: 1 });
  checkout("C:\\r\\sub", "C:/r", { stdout: remotesV(set, "\r\n") }, { code: 1 });
}
// gh-resolved marks and insteadOf configuration.
const two = remotesV([["origin", "git@github.com:me/fork.git"], ["upstream", "git@github.com:org/proj.git"]]);
for (const cfg of [
  "remote.origin.gh-resolved base\n",
  "remote.upstream.gh-resolved base\n",
  "remote.origin.gh-resolved org/proj\n",
  "remote.origin.gh-resolved ORG/PROJ\n",
  "remote.origin.gh-resolved nope/none\n",
  "remote.origin.gh-resolved base\nremote.upstream.gh-resolved base\n",
  "remote.ghost.gh-resolved base\n",
  "remote.origin.gh-resolved base\r\n",
  "  remote.origin.gh-resolved   base  \n",
  "remote.origin.url git@github.com:me/fork.git\nremote.upstream.url git@github.com:org/proj.git\n",
  "remote.origin.url github:me/fork\n",
  "remote.origin.url https://mirror.example/me/fork.git\n",
  "remote.origin.url https://github.com/me/fork.git\nremote.origin.url https://second.example/x.git\n",
  "remote.origin.url C:/local/repo\n",
  "remote.upstream.url gh:org/proj\n",
  "remote.a.b.url git@github.com:x/y.git\n",
]) {
  checkout("/r", "/r", { stdout: two }, { stdout: cfg });
}
// insteadOf rewrote a recognized remote to a proxy; the configured URL wins.
checkout("/r", "/r", { stdout: remotesV([["origin", "https://proxy.corp/github/o/r.git"]]) }, { stdout: "remote.origin.url https://github.com/o/r.git\n" });
checkout("/r", "/r", { stdout: remotesV([["origin", "https://github.com/o/r.git"]]) }, { stdout: "remote.origin.url github:o/r\n" });
checkout("/r", "/r", { stdout: remotesV([["origin", "https://gitlab.com/o/r.git"]]) }, { stdout: "remote.origin.url github:o/r\n" });
checkout("/r", "/r", { stdout: remotesV([["origin", "https://proxy.corp/o/r.git"]]) }, { stdout: "remote.origin.url gitlab:o/r\n" });
// Failing probes.
add("/r", { processes: { [k("git", "-C", "/r", "rev-parse", "--show-toplevel")]: { stdout: "/r\n", timedOut: true } } });
add("/r", { processes: { [k("git", "-C", "/r", "rev-parse", "--show-toplevel")]: { fail: true } } });
add("/r", { processes: { [k("git", "-C", "/r", "rev-parse", "--show-toplevel")]: { stdout: "" } } });
add("/r", { processes: { [k("git", "-C", "/r", "rev-parse", "--show-toplevel")]: { stdout: "\n" } } });
add("/r", { processes: { [k("git", "-C", "/r", "rev-parse", "--show-toplevel")]: { stdout: "/r\r\n" }, [k("git", "-C", "/r\r", "remote", "-v")]: { stdout: remotesV([["origin", "git@github.com:o/r.git"]]) } } });
add("/r", { processes: { [k("git", "-C", "/r", "rev-parse", "--show-toplevel")]: { stdout: "/r\n" }, [k("git", "-C", "/r", "remote", "-v")]: { code: 1 } } });
add("/r", { processes: { [k("git", "-C", "/r", "rev-parse", "--show-toplevel")]: { stdout: "/r\n" }, [k("git", "-C", "/r", "remote", "-v")]: { fail: true } } });
add("/r", { processes: { [k("git", "-C", "/r", "rev-parse", "--show-toplevel")]: { stdout: "/r\n" }, [k("git", "-C", "/r", "remote", "-v")]: { stdout: remotesV([["origin", "git@github.com:o/r.git"]]) }, [k("git", "-C", "/r", ...CFG)]: { fail: true } } });
add("/r", { processes: { [k("git", "-C", "/r", "rev-parse", "--show-toplevel")]: { stdout: "/r\n" }, [k("git", "-C", "/r", "remote", "-v")]: { stdout: remotesV([["origin", "git@github.com:o/r.git"]]), timedOut: true, code: null } } });
// Folders that are not checkouts.
for (const folder of ["missing", "file", "error"]) add("/r", { folder });
add("/r", {});
for (const [entries, links] of [[["HEAD"], []], [[".git"], []], [["HEAD", ".git"], []], [[], ["HEAD"]], [[], [".git"]]]) {
  for (const bare of [{ stdout: "true\n/srv/r.git\n" }, { stdout: "false\n/r/.git\n" }, { code: 128 }, { stdout: "true\n" }, { stdout: "true\n/a\nb\n" }, { timedOut: true }, { fail: true }]) {
    const p = {};
    for (const [gitDir] of [["."], [".git"]]) {
      p[k("git", "-C", "/r", `--git-dir=${gitDir}`, "rev-parse", "--is-bare-repository", "--absolute-git-dir")] = bare;
    }
    p[k("git", "-C", "/srv/r.git", "--git-dir=.", "remote", "-v")] = { stdout: remotesV([["origin", "git@github.com:o/r.git"]]) };
    add("/r", { entries, links, processes: p });
  }
}
// A bare repository found through `.git` only.
add("/r", { entries: [".git"], processes: {
  [k("git", "-C", "/r", "--git-dir=.", "rev-parse", "--is-bare-repository", "--absolute-git-dir")]: { stdout: "true\n/x\n" },
  [k("git", "-C", "/r", "--git-dir=.git", "rev-parse", "--is-bare-repository", "--absolute-git-dir")]: { stdout: "true\n/srv/b.git\n" },
  [k("git", "-C", "/srv/b.git", "--git-dir=.", "remote", "-v")]: { stdout: remotesV([["upstream", "https://gitlab.com/g/p"]]) },
} });
// SSH host aliases.
const ssh = (host, out) => ({ [k("ssh", "-G", host)]: out });
for (const [remote, answers] of [
  ["git@github.com-personal:owner/repo.git", ssh("git@github.com-personal", { stdout: "user git\nhostname github.com\nport 22\n" })],
  ["git@work:owner/repo.git", ssh("git@work", { stdout: "hostname gitlab.com\n" })],
  ["git@work:owner/repo.git", ssh("git@work", { stdout: "hostname GITLAB.COM \n" })],
  ["git@work:owner/repo.git", ssh("git@work", { stdout: "hostname 10.0.0.1\n" })],
  ["git@work:owner/repo.git", ssh("git@work", { stdout: "hostname work\n" })],
  ["git@work:owner/repo.git", ssh("git@work", { stdout: "hostname bad_host!\n" })],
  ["git@work:owner/repo.git", ssh("git@work", { code: 255 })],
  ["git@work:owner/repo.git", ssh("git@work", { fail: true })],
  ["git@work:owner/repo.git", ssh("git@work", { stdout: "user git\n" })],
  ["git@corp.example:owner/repo.git", ssh("git@corp.example", { stdout: "hostname github.com\n" })],
  ["git@corp.example:owner/repo.git", ssh("git@corp.example", { stdout: "hostname internal.example\n" })],
  ["git@github.com:owner/repo.git", ssh("git@github.com", { stdout: "hostname evil.example\n" })],
  ["ssh://git@work/owner/repo.git", ssh("git@work", { stdout: "hostname github.com\n" })],
  ["ssh://work:2222/owner/repo.git", ssh("work", { stdout: "hostname bitbucket.org\n" })],
  ["work:owner/repo.git", ssh("work", { stdout: "hostname github.com\n" })],
  ["git@-oProxy:owner/repo.git", ssh("git@-oProxy", { stdout: "hostname github.com\n" })],
  ["git@[::1]:owner/repo.git", {}],
]) {
  checkout("/r", "/r", { stdout: remotesV([["origin", remote]]) }, { code: 1 }, answers);
}
// Primary upstream with an origin behind an alias, and the reverse.
checkout("/r", "/r", { stdout: remotesV([["origin", "git@gh-me:me/fork.git"], ["upstream", "git@github.com:org/proj.git"]]) }, { code: 1 }, ssh("git@gh-me", { stdout: "hostname github.com\n" }));
checkout("/r", "/r", { stdout: remotesV([["origin", "git@github.com:org/proj.git"], ["upstream", "git@gh-org:org/proj.git"]]) }, { code: 1 }, ssh("git@gh-org", { stdout: "hostname github.com\n" }));
checkout("/r", "/r", { stdout: remotesV([["origin", "git@gitlab.com:me/proj.git"], ["upstream", "git@github.com:org/proj.git"]]) }, { code: 1 });
fs.writeFileSync(process.argv[2], lines.map((l) => JSON.stringify(l)).join("\n") + "\n");
console.log(lines.length, "worlds");
