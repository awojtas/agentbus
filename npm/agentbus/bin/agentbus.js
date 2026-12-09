#!/usr/bin/env node
'use strict';
// Runs the binary for this platform, which ships in this package.
const { spawnSync } = require('child_process');
const fs = require('fs');
const path = require('path');

const platform = `${process.platform}-${process.arch}`;
const exe = process.platform === 'win32' ? 'agentbus.exe' : 'agentbus';
const bin = path.join(__dirname, '..', platform, exe);
if (!fs.existsSync(bin)) {
  console.error(`agentbus: no binary for ${platform}. agentbus runs on linux-x64, linux-arm64, win32-x64 and win32-arm64.`);
  process.exit(1);
}
const r = spawnSync(bin, process.argv.slice(2), { stdio: 'inherit' });
if (r.error) {
  console.error(`agentbus: ${r.error.message}`);
  process.exit(1);
}
if (r.signal) process.kill(process.pid, r.signal);
process.exit(r.status);
