"use strict";

const assert = require('node:assert/strict');
const policy = require('../ui/static/portfolio_poll_policy.js');

assert.equal(policy.delay(true, 0, false), 3000);
assert.equal(policy.delay(false, 0, false), 30000);
assert.equal(policy.delay(true, 1, false), 6000);
assert.equal(policy.delay(true, 20, false), 120000);
assert.equal(policy.delay(false, 20, false), 120000);
assert.equal(policy.delay(true, 0, true), null);
assert.equal(policy.apply(8, 8, false), true);
assert.equal(policy.apply(7, 8, false), false);
assert.equal(policy.apply(8, 8, true), false);
assert.equal(policy.replaceEditor(false, false), true);
assert.equal(policy.replaceEditor(true, false), false);
assert.equal(policy.replaceEditor(false, true), false);
assert.equal(policy.conflictQuery('?app_id=dip&page=3&sort=net_pnl_desc&expected_read_token=abc').toString(),
             'app_id=dip&sort=net_pnl_desc');

process.stdout.write('portfolio poll critical decisions passed\n');
