// rust-anything scaffold entry (rust/forge-tanstack-source-rs): what repository identity asks this host. Delete at cut-over.
import { recognizeRemoteWith } from "@t3tools/source-control-core/shared/definition";
import { definition } from "./definition.ts";

export function recognizeRemote(remoteUrl: string): string | null {
  const provider = recognizeRemoteWith(definition, remoteUrl);
  return provider === null ? null : JSON.stringify(provider);
}

export function publicHost(): string | null {
  return definition.publicHost;
}

export function repositoryKeyFromRemote(key: string): string | null {
  return definition.repositoryKeyFromRemote?.(key) ?? null;
}

