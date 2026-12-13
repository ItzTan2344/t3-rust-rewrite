// Scaffold for rust/desktopbootstraptoken-rs: the original's Effects run synchronously. Delete at cut-over.
import * as PlatformNodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Effect from "effect/Effect";

import {
  DESKTOP_BOOTSTRAP_TOKEN_WINDOW_MS,
  currentDesktopBootstrapToken as current,
  isValidDesktopBootstrapToken as isValid,
} from "./desktopBootstrapToken.ts";

export const desktopBootstrapTokenWindowMs = (): number => DESKTOP_BOOTSTRAP_TOKEN_WINDOW_MS;

export const currentDesktopBootstrapToken = (secret: string, nowMs: number): string =>
  Effect.runSync(current(secret, nowMs).pipe(Effect.provide(PlatformNodeCrypto.layerMac)));

export const isValidDesktopBootstrapToken = (
  secret: string,
  token: string,
  nowMs: number,
): boolean =>
  Effect.runSync(isValid(secret, token, nowMs).pipe(Effect.provide(PlatformNodeCrypto.layerMac)));
