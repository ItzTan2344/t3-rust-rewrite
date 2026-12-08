// rust-anything scaffold entry (rust/remoteidentity-rs): the registry calls repository identity makes. Delete at cut-over.
import { parseGitRemoteHost as parseGitRemoteHostOriginal } from "@t3tools/source-control-core/shared/definition";
import { repositoryPathFromRemoteUrl as repositoryPathFromRemoteUrlOriginal } from "@t3tools/source-control-core/server/SourceControlProvider";
import { builtInSourceControlDefinitions } from "./registry.ts";

export function parseGitRemoteHost(remoteUrl: string): string | null {
  const remote = parseGitRemoteHostOriginal(remoteUrl);
  return remote === null ? null : JSON.stringify(remote);
}

export function recognizeRemote(remoteUrl: string): string | null {
  const provider = builtInSourceControlDefinitions.recognizeRemote(remoteUrl);
  return provider === null ? null : JSON.stringify(provider);
}

export function repositoryKeyFromRemote(remoteUrl: string): string {
  return builtInSourceControlDefinitions.repositoryKeyFromRemote(remoteUrl);
}

export function publicHostKind(hostname: string): string | null {
  return builtInSourceControlDefinitions.findByPublicHost(hostname)?.kind ?? null;
}

export function repositoryPathFromRemoteUrl(url: string | null): string | null {
  return repositoryPathFromRemoteUrlOriginal(url);
}
