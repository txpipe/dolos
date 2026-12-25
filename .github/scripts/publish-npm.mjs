import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const EXPECTED_PACKAGE = "@txpipe/dolos";
export const ASSET_NAME = "dolos-npm-package.tar.gz";
export const DEFAULT_REPO = "txpipe/dolos";
export const MIN_NPM_VERSION = "11.5.1";

const TAG_RE =
  /^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$/;
const SEMVER_RE =
  /^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$/;
const NUMERIC_ID_RE = /^(0|[1-9][0-9]*)$/;
const PACKAGE_JSON_ENTRY_RE = /^(?:\.\/)?package\/package\.json$/;

export function parseReleaseTag(tag) {
  if (typeof tag !== "string") {
    throw new Error(`Invalid release tag: expected a string, got ${typeof tag}`);
  }
  const match = TAG_RE.exec(tag);
  if (!match) {
    throw new Error(
      `Invalid release tag "${tag}": expected v<major>.<minor>.<patch> with optional prerelease`,
    );
  }
  return {
    tag,
    version: tag.slice(1),
    major: Number(match[1]),
    minor: Number(match[2]),
    patch: Number(match[3]),
    prerelease: match[4] ?? null,
  };
}

export function parseSemver(version) {
  if (typeof version !== "string") {
    throw new Error(`Invalid semver version: expected a string, got ${typeof version}`);
  }
  const match = SEMVER_RE.exec(version);
  if (!match) {
    throw new Error(`Invalid semver version "${version}"`);
  }
  return {
    major: Number(match[1]),
    minor: Number(match[2]),
    patch: Number(match[3]),
    prerelease: match[4] ? match[4].split(".") : [],
  };
}

export function compareSemver(a, b) {
  const va = parseSemver(a);
  const vb = parseSemver(b);

  if (va.major !== vb.major) return va.major < vb.major ? -1 : 1;
  if (va.minor !== vb.minor) return va.minor < vb.minor ? -1 : 1;
  if (va.patch !== vb.patch) return va.patch < vb.patch ? -1 : 1;

  const aPre = va.prerelease;
  const bPre = vb.prerelease;
  if (aPre.length === 0 && bPre.length === 0) return 0;
  if (aPre.length === 0) return 1;
  if (bPre.length === 0) return -1;

  const len = Math.min(aPre.length, bPre.length);
  for (let i = 0; i < len; i++) {
    const ia = aPre[i];
    const ib = bPre[i];
    if (ia === ib) continue;

    const aNum = NUMERIC_ID_RE.test(ia);
    const bNum = NUMERIC_ID_RE.test(ib);
    if (aNum && bNum) {
      const na = Number(ia);
      const nb = Number(ib);
      return na < nb ? -1 : 1;
    }
    if (aNum) return -1;
    if (bNum) return 1;
    return ia < ib ? -1 : 1;
  }

  if (aPre.length === bPre.length) return 0;
  return aPre.length < bPre.length ? -1 : 1;
}

export function chooseDistTag(version, latestVersion) {
  const parsed = parseSemver(version);
  if (parsed.prerelease.length > 0) {
    return { action: "skip", distTag: null, reason: "prerelease" };
  }

  if (typeof latestVersion !== "string" || latestVersion.length === 0) {
    throw new Error("Missing latest version from npm registry");
  }
  const cmp = compareSemver(version, latestVersion);
  if (cmp < 0) {
    return { action: "publish", distTag: "lts-v1", reason: "lower-than-latest" };
  }
  return {
    action: "publish",
    distTag: "latest",
    reason: cmp > 0 ? "higher-than-latest" : "equal-to-latest",
  };
}

export function readPackageJsonFromTarball(tarballPath, execFile = execFileSync) {
  const listing = String(execFile("tar", ["-tzf", tarballPath], { encoding: "utf8" }));
  const matches = listing
    .split(/\r?\n/)
    .filter((entry) => PACKAGE_JSON_ENTRY_RE.test(entry));

  if (matches.length !== 1) {
    throw new Error(
      `Expected exactly one package/package.json in ${tarballPath}, found ${matches.length}`,
    );
  }

  const raw = String(execFile("tar", ["-xOzf", tarballPath, matches[0]], { encoding: "utf8" }));
  return JSON.parse(raw);
}

export function verifyTarballMetadata(pkg, expectedVersion, expectedName = EXPECTED_PACKAGE) {
  if (!pkg || typeof pkg !== "object") {
    throw new Error("Invalid package.json in tarball: expected an object");
  }
  if (pkg.name !== expectedName) {
    throw new Error(
      `Package name mismatch in tarball: expected "${expectedName}", got "${pkg.name}"`,
    );
  }
  if (pkg.version !== expectedVersion) {
    throw new Error(
      `Package version mismatch for tag v${expectedVersion}: expected "${expectedVersion}", got "${pkg.version}"`,
    );
  }
}

export function queryNpmRegistry(packageName, execFile = execFileSync) {
  const raw = String(
    execFile("npm", ["view", packageName, "versions", "dist-tags", "--json"], {
      encoding: "utf8",
    }),
  );
  const data = JSON.parse(raw);
  if (!data || typeof data !== "object") {
    throw new Error(`Unexpected npm view response for ${packageName}`);
  }

  let versions = [];
  if (Array.isArray(data.versions)) {
    versions = data.versions;
  } else if (typeof data.versions === "string" && data.versions.length > 0) {
    versions = [data.versions];
  }

  const latest = data["dist-tags"]?.latest;
  if (versions.length === 0 || typeof latest !== "string" || latest.length === 0) {
    throw new Error(`Incomplete npm registry data for ${packageName}: missing versions or latest dist-tag`);
  }

  return { versions, latest };
}

export function checkNpmVersion(execFile = execFileSync) {
  const npmVersion = String(execFile("npm", ["--version"], { encoding: "utf8" })).trim();
  if (compareSemver(npmVersion, MIN_NPM_VERSION) < 0) {
    throw new Error(
      `npm ${npmVersion} is too old for trusted publishing; requires >= ${MIN_NPM_VERSION}`,
    );
  }
  return npmVersion;
}

export function downloadReleaseAsset(tag, repo, destDir, execFile = execFileSync) {
  execFile(
    "gh",
    ["release", "download", tag, "--repo", repo, "--pattern", ASSET_NAME, "--dir", destDir],
    { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] },
  );
  const assetPath = path.join(destDir, ASSET_NAME);
  if (!fs.existsSync(assetPath)) {
    throw new Error(`Release asset ${ASSET_NAME} not found after downloading from ${repo}@${tag}`);
  }
  return assetPath;
}

export function publishNpm({
  tag,
  repo = DEFAULT_REPO,
  tarballPath = null,
  dryRun = false,
  execFile = execFileSync,
  log = console.log,
}) {
  const parsed = parseReleaseTag(tag);
  if (parsed.prerelease !== null) {
    log(`Skipping pre-release ${parsed.tag} (${parsed.version}): pre-releases are not published to npm.`);
    return { status: "skipped-prerelease", version: parsed.version };
  }

  let tmpDir = null;
  let tarball = tarballPath;
  try {
    if (!tarball) {
      tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "dolos-publish-npm-"));
      log(`Downloading ${ASSET_NAME} from ${repo}@${parsed.tag}...`);
      tarball = downloadReleaseAsset(parsed.tag, repo, tmpDir, execFile);
    }

    const pkg = readPackageJsonFromTarball(tarball, execFile);
    verifyTarballMetadata(pkg, parsed.version, EXPECTED_PACKAGE);
    log(`Verified tarball metadata: ${pkg.name}@${pkg.version} matches ${parsed.tag}.`);

    const registry = queryNpmRegistry(EXPECTED_PACKAGE, execFile);
    if (registry.versions.includes(parsed.version)) {
      log(`${EXPECTED_PACKAGE}@${parsed.version} is already published on npm; nothing to do.`);
      return { status: "already-published", version: parsed.version };
    }

    const choice = chooseDistTag(parsed.version, registry.latest);
    log(
      `Selected dist-tag "${choice.distTag}" for ${parsed.version} (current latest: ${registry.latest}, reason: ${choice.reason}).`,
    );

    const npmVersion = checkNpmVersion(execFile);
    log(`Runtime versions: node ${process.version}, npm ${npmVersion}.`);

    const args = ["publish", "--access", "public", "--tag", choice.distTag];
    if (dryRun) {
      args.push("--dry-run");
    }
    args.push(tarball);

    execFile("npm", args, { stdio: "inherit" });
    return {
      status: dryRun ? "dry-run" : "published",
      version: parsed.version,
      distTag: choice.distTag,
    };
  } finally {
    if (tmpDir) {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  }
}

function parseArgs(argv) {
  const opts = {
    tag: process.env.RELEASE_TAG,
    repo: process.env.GH_REPO || DEFAULT_REPO,
    tarballPath: null,
    dryRun: false,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--dry-run") {
      opts.dryRun = true;
    } else if (arg === "--tag" || arg === "--repo" || arg === "--tarball") {
      const value = argv[++i];
      if (value === undefined) {
        throw new Error(`Missing value for ${arg}`);
      }
      if (arg === "--tag") opts.tag = value;
      if (arg === "--repo") opts.repo = value;
      if (arg === "--tarball") opts.tarballPath = value;
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }

  return opts;
}

const isMain =
  process.argv[1] !== undefined &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);

if (isMain) {
  let opts;
  try {
    opts = parseArgs(process.argv.slice(2));
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exit(2);
  }

  try {
    publishNpm(opts);
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exit(1);
  }
}
