import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, describe, it } from "node:test";

import {
  ASSET_NAME,
  EXPECTED_PACKAGE,
  chooseDistTag,
  compareSemver,
  parseReleaseTag,
  publishNpm,
  readPackageJsonFromTarball,
  verifyTarballMetadata,
} from "./publish-npm.mjs";

const tmpDirs = [];

function createTempDir(prefix) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  tmpDirs.push(dir);
  return dir;
}

function createTarball(files) {
  const root = createTempDir("dolos-npm-test-");
  const stageDir = path.join(root, "stage");
  fs.mkdirSync(stageDir, { recursive: true });

  for (const [relPath, content] of Object.entries(files)) {
    const fullPath = path.join(stageDir, relPath);
    fs.mkdirSync(path.dirname(fullPath), { recursive: true });
    fs.writeFileSync(fullPath, content);
  }

  const tarballPath = path.join(root, ASSET_NAME);
  execFileSync("tar", ["-czf", tarballPath, "-C", stageDir, ...Object.keys(files)]);
  return tarballPath;
}

function packageJson(name, version) {
  return JSON.stringify({ name, version }, null, 2);
}

after(() => {
  for (const dir of tmpDirs) {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("parseReleaseTag", () => {
  it("accepts valid release and prerelease tags", () => {
    assert.deepEqual(parseReleaseTag("v1.6.7"), {
      tag: "v1.6.7",
      version: "1.6.7",
      major: 1,
      minor: 6,
      patch: 7,
      prerelease: null,
    });
    assert.deepEqual(parseReleaseTag("v2.0.0"), {
      tag: "v2.0.0",
      version: "2.0.0",
      major: 2,
      minor: 0,
      patch: 0,
      prerelease: null,
    });
    assert.equal(parseReleaseTag("v2.0.0-beta.5").prerelease, "beta.5");
    assert.equal(parseReleaseTag("v1.0.0-rc.12").prerelease, "rc.12");
  });

  it("rejects non-release tags and malformed values", () => {
    for (const bad of [
      "chart-dolos-v0.2.0",
      "1.6.7",
      "",
      " v1.6.7",
      "v1.6",
      "v1.6.7/extra",
      "v1.6.7;rm -rf /",
      null,
      undefined,
    ]) {
      assert.throws(() => parseReleaseTag(bad));
    }
  });
});

describe("compareSemver", () => {
  it("orders versions numerically rather than lexicographically", () => {
    assert.equal(compareSemver("1.10.0", "1.6.7"), 1);
    assert.equal(compareSemver("1.6.7", "1.10.0"), -1);
    assert.equal(compareSemver("2.0.0", "1.99.99"), 1);
    assert.equal(compareSemver("1.6.7", "1.6.6"), 1);
    assert.equal(compareSemver("1.6.7", "1.6.7"), 0);
  });

  it("orders prerelease versions according to semver", () => {
    assert.equal(compareSemver("2.0.0", "2.0.0-beta.5"), 1);
    assert.equal(compareSemver("2.0.0-beta.5", "2.0.0"), -1);
    assert.equal(compareSemver("2.0.0-beta.10", "2.0.0-beta.2"), 1);
    assert.equal(compareSemver("1.6.8", "2.0.0-beta.1"), -1);
  });
});

describe("chooseDistTag", () => {
  it("uses latest when version is higher than current latest", () => {
    assert.deepEqual(chooseDistTag("1.6.7", "1.6.6"), {
      action: "publish",
      distTag: "latest",
      reason: "higher-than-latest",
    });
    assert.deepEqual(chooseDistTag("1.10.0", "1.6.6"), {
      action: "publish",
      distTag: "latest",
      reason: "higher-than-latest",
    });
    assert.deepEqual(chooseDistTag("2.0.0", "1.6.7"), {
      action: "publish",
      distTag: "latest",
      reason: "higher-than-latest",
    });
  });

  it("uses lts-v1 when version is lower than current latest", () => {
    assert.deepEqual(chooseDistTag("1.6.8", "2.0.0"), {
      action: "publish",
      distTag: "lts-v1",
      reason: "lower-than-latest",
    });
    assert.deepEqual(chooseDistTag("1.6.7", "1.10.0"), {
      action: "publish",
      distTag: "lts-v1",
      reason: "lower-than-latest",
    });
  });

  it("skips prerelease versions", () => {
    assert.deepEqual(chooseDistTag("2.0.0-beta.6", "1.6.7"), {
      action: "skip",
      distTag: null,
      reason: "prerelease",
    });
    assert.deepEqual(chooseDistTag("1.7.0-rc.1", "2.0.0"), {
      action: "skip",
      distTag: null,
      reason: "prerelease",
    });
  });

  it("throws on missing or invalid latest version", () => {
    assert.throws(() => chooseDistTag("1.6.7", ""));
    assert.throws(() => chooseDistTag("1.6.7", null));
    assert.throws(() => chooseDistTag("1.6.7", "not-semver"));
  });
});

describe("tarball metadata checks", () => {
  it("reads and accepts matching package metadata", () => {
    const tarball = createTarball({
      "package/package.json": packageJson(EXPECTED_PACKAGE, "1.6.7"),
    });
    const pkg = readPackageJsonFromTarball(tarball);
    assert.doesNotThrow(() => verifyTarballMetadata(pkg, "1.6.7"));
  });

  it("refuses mismatched package name", () => {
    const tarball = createTarball({
      "package/package.json": packageJson("@other/dolos", "1.6.7"),
    });
    const pkg = readPackageJsonFromTarball(tarball);
    assert.throws(() => verifyTarballMetadata(pkg, "1.6.7"), /Package name mismatch/);
  });

  it("refuses mismatched package version", () => {
    const tarball = createTarball({
      "package/package.json": packageJson(EXPECTED_PACKAGE, "1.6.7"),
    });
    const pkg = readPackageJsonFromTarball(tarball);
    assert.throws(() => verifyTarballMetadata(pkg, "1.6.8"), /Package version mismatch/);
    assert.throws(() => verifyTarballMetadata(pkg, "1.6.6"), /Package version mismatch/);
  });

  it("refuses tarballs missing package/package.json", () => {
    const tarball = createTarball({
      "package/README.md": "hello",
    });
    assert.throws(() => readPackageJsonFromTarball(tarball), /package\/package\.json/);
  });
});

describe("publishNpm", () => {
  function makeStub({ registryJson = null, npmVersion = "11.6.0", registryError = null } = {}) {
    const calls = [];
    const execFile = (cmd, args, opts) => {
      calls.push({ cmd, args });
      if (cmd === "tar") {
        return execFileSync(cmd, args, opts);
      }
      if (cmd === "npm" && args[0] === "view") {
        if (registryError) throw registryError;
        return JSON.stringify(registryJson);
      }
      if (cmd === "npm" && args[0] === "--version") {
        return `${npmVersion}\n`;
      }
      if (cmd === "npm" && args[0] === "publish") {
        return "";
      }
      throw new Error(`Unexpected command: ${cmd} ${args.join(" ")}`);
    };
    return { calls, execFile };
  }

  it("skips prerelease tags without calling gh or npm", () => {
    const calls = [];
    const res = publishNpm({
      tag: "v2.0.0-beta.6",
      execFile: (cmd, args) => {
        calls.push({ cmd, args });
        throw new Error("Should not invoke external commands for prerelease");
      },
      log: () => {},
    });
    assert.deepEqual(res, { status: "skipped-prerelease", version: "2.0.0-beta.6" });
    assert.equal(calls.length, 0);
  });

  it("returns already-published without invoking npm publish", () => {
    const tarball = createTarball({
      "package/package.json": packageJson(EXPECTED_PACKAGE, "1.6.6"),
    });
    const { calls, execFile } = makeStub({
      registryJson: { versions: ["1.6.5", "1.6.6"], "dist-tags": { latest: "1.6.6" } },
    });
    const res = publishNpm({ tag: "v1.6.6", tarballPath: tarball, execFile, log: () => {} });
    assert.deepEqual(res, { status: "already-published", version: "1.6.6" });
    assert.equal(
      calls.some((c) => c.cmd === "npm" && c.args[0] === "publish"),
      false,
    );
  });

  it("publishes higher than latest under the latest dist-tag", () => {
    const tarball = createTarball({
      "package/package.json": packageJson(EXPECTED_PACKAGE, "1.6.7"),
    });
    const { calls, execFile } = makeStub({
      registryJson: { versions: ["1.6.6"], "dist-tags": { latest: "1.6.6" } },
    });
    const res = publishNpm({ tag: "v1.6.7", tarballPath: tarball, execFile, log: () => {} });
    assert.deepEqual(res, { status: "published", version: "1.6.7", distTag: "latest" });
    const publishCall = calls.find((c) => c.cmd === "npm" && c.args[0] === "publish");
    assert.deepEqual(publishCall.args, ["publish", "--access", "public", "--tag", "latest", tarball]);
  });

  it("publishes lower than latest under the lts-v1 dist-tag", () => {
    const tarball = createTarball({
      "package/package.json": packageJson(EXPECTED_PACKAGE, "1.6.8"),
    });
    const { calls, execFile } = makeStub({
      registryJson: { versions: ["1.6.7", "2.0.0"], "dist-tags": { latest: "2.0.0" } },
    });
    const res = publishNpm({ tag: "v1.6.8", tarballPath: tarball, execFile, log: () => {} });
    assert.deepEqual(res, { status: "published", version: "1.6.8", distTag: "lts-v1" });
    const publishCall = calls.find((c) => c.cmd === "npm" && c.args[0] === "publish");
    assert.deepEqual(publishCall.args, ["publish", "--access", "public", "--tag", "lts-v1", tarball]);
  });

  it("handles a single string versions field from npm view", () => {
    const tarball = createTarball({
      "package/package.json": packageJson(EXPECTED_PACKAGE, "1.0.1"),
    });
    const { calls, execFile } = makeStub({
      registryJson: { versions: "1.0.0", "dist-tags": { latest: "1.0.0" } },
    });
    const res = publishNpm({ tag: "v1.0.1", tarballPath: tarball, execFile, log: () => {} });
    assert.deepEqual(res, { status: "published", version: "1.0.1", distTag: "latest" });
    assert.equal(
      calls.some((c) => c.cmd === "npm" && c.args[0] === "publish"),
      true,
    );
  });

  it("fails closed when npm registry lookup fails", () => {
    const tarball = createTarball({
      "package/package.json": packageJson(EXPECTED_PACKAGE, "1.6.7"),
    });
    const { calls, execFile } = makeStub({
      registryError: new Error("registry unavailable"),
    });
    assert.throws(
      () => publishNpm({ tag: "v1.6.7", tarballPath: tarball, execFile, log: () => {} }),
      /registry unavailable/,
    );
    assert.equal(
      calls.some((c) => c.cmd === "npm" && c.args[0] === "publish"),
      false,
    );
  });

  it("refuses npm older than 11.5.1 before publishing", () => {
    const tarball = createTarball({
      "package/package.json": packageJson(EXPECTED_PACKAGE, "1.6.7"),
    });
    const { calls, execFile } = makeStub({
      registryJson: { versions: ["1.6.6"], "dist-tags": { latest: "1.6.6" } },
      npmVersion: "11.5.0",
    });
    assert.throws(
      () => publishNpm({ tag: "v1.6.7", tarballPath: tarball, execFile, log: () => {} }),
      /too old/,
    );
    assert.equal(
      calls.some((c) => c.cmd === "npm" && c.args[0] === "publish"),
      false,
    );
  });

  it("refuses a wrong tag even when that version is already on npm", () => {
    const tarball = createTarball({
      "package/package.json": packageJson(EXPECTED_PACKAGE, "1.6.7"),
    });
    const { calls, execFile } = makeStub({
      registryJson: { versions: ["1.6.6", "1.6.7"], "dist-tags": { latest: "1.6.7" } },
    });
    assert.throws(
      () => publishNpm({ tag: "v1.6.6", tarballPath: tarball, execFile, log: () => {} }),
      /Package version mismatch/,
    );
    assert.equal(
      calls.some((c) => c.cmd === "npm" && c.args[0] === "view"),
      false,
    );
  });
});
