#!/usr/bin/env node
import { runCheck } from "../../formal/run-check.mjs";

await runCheck(import.meta.url);
