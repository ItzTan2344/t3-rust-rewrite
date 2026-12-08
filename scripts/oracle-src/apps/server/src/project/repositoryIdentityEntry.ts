// rust-anything scaffold entry (rust/repoidentity-rs): the real resolver over a scripted world of
// git and ssh answers and folder facts. Delete at cut-over.
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as PlatformError from "effect/PlatformError";

import * as ProcessRunner from "../processRunner.ts";
import * as RepositoryIdentityResolver from "./RepositoryIdentityResolver.ts";

export interface Answer {
  readonly code?: number | null;
  readonly stdout?: string;
  readonly timedOut?: boolean;
  readonly fail?: boolean;
}

export interface World {
  readonly folder?: "dir" | "file" | "missing" | "error";
  readonly entries?: ReadonlyArray<string>;
  readonly links?: ReadonlyArray<string>;
  readonly processes?: Readonly<Record<string, Answer>>;
}

const baseName = (path: string) => path.split(/[\\/]/).at(-1) ?? path;

/** `world`: folder facts, and process answers keyed by `JSON.stringify([command, ...args])`. */
export async function resolveRepositoryIdentity(cwd: string, world: World): Promise<string> {
  const w = world;
  const calls: Array<ReadonlyArray<string>> = [];
  const runner: ProcessRunner.ProcessRunner["Service"] = {
    run: (input) => {
      const call = [input.command, ...input.args];
      calls.push(call);
      const answer = w.processes?.[JSON.stringify(call)] ?? { code: 128 };
      if (answer.fail) {
        return Effect.fail(
          new ProcessRunner.ProcessSpawnError({ command: input.command, argumentCount: input.args.length, cause: "scripted" }),
        );
      }
      return Effect.succeed({
        stdout: answer.stdout ?? "",
        stderr: "",
        code: (answer.code ?? 0) as never,
        timedOut: answer.timedOut ?? false,
        stdoutTruncated: false,
        stderrTruncated: false,
        stdoutInvalidUtf8: false,
        stderrInvalidUtf8: false,
      });
    },
  };
  const fileSystem = FileSystem.makeNoop({
    stat: () => {
      switch (w.folder ?? "dir") {
        case "dir":
          return Effect.succeed({ type: "Directory" } as never);
        case "file":
          return Effect.succeed({ type: "File" } as never);
        case "missing":
          return Effect.fail(
            PlatformError.systemError({ _tag: "NotFound", module: "FileSystem", method: "stat" }),
          );
        default:
          return Effect.fail(
            PlatformError.systemError({ _tag: "PermissionDenied", module: "FileSystem", method: "stat" }),
          );
      }
    },
    exists: (path) => Effect.succeed((w.entries ?? []).includes(baseName(path))),
    readLink: (path) =>
      (w.links ?? []).includes(baseName(path))
        ? Effect.succeed("missing-target")
        : Effect.fail(
            PlatformError.systemError({ _tag: "NotFound", module: "FileSystem", method: "readLink" }),
          ),
  });
  const identity = await Effect.runPromise(
    Effect.gen(function* () {
      const resolver = yield* RepositoryIdentityResolver.make();
      return yield* resolver.resolve(cwd);
    }).pipe(
      Effect.provideService(ProcessRunner.ProcessRunner, runner),
      Effect.provideService(FileSystem.FileSystem, fileSystem),
      Effect.provide(NodeServices.layer),
    ),
  );
  return JSON.stringify({ identity, calls });
}
