import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as ConversationBackupService from "./ConversationBackupService.ts";
import * as EventSink from "./EventSink.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";

const createdAt = DateTime.makeUnsafe("2026-10-19T12:00:00.000Z");
const instanceId = ProviderInstanceId.make("codex");

/** One machine: its own database and state folder, backing up to `repository`. */
const machine = Effect.fn("test.machine")(function* (
  name: string,
  repository: string,
  thread: Partial<OrchestrationV2AppThread> = {},
) {
  const threadId = ThreadId.make(name);
  const layerDatabase = SqlitePersistence.layerMemory;
  const settings = { conversationBackupRepository: repository };
  const layerConfig = ServerConfig.layerTest(process.cwd(), { prefix: `t3-backup-${name}-` });
  const runtime = yield* Layer.build(
    Layer.mergeAll(
      ProviderReplayHarness.layerWithRegistry(
        { name },
        ProviderAdapterRegistry.layerFromAdapters([]),
        { databaseLayer: layerDatabase, runEffectWorker: false, settings },
      ),
      ProjectStore.layer.pipe(Layer.provide(layerDatabase)),
      ServerSettings.layerTest(settings),
      VcsProcess.layer.pipe(Layer.provideMerge(layerConfig)),
      NodeCrypto.layerDigest,
    ),
  );
  const service = yield* ConversationBackupService.make.pipe(Effect.provideContext(runtime));
  const sink = Context.get(runtime, EventSink.EventSinkV2);
  let events = 0;
  const write = (event: Pick<OrchestrationV2DomainEvent, "type" | "payload">) =>
    sink.write({
      events: [
        {
          ...event,
          id: EventId.make(`${name}:${events++}`),
          threadId,
          occurredAt: createdAt,
        } as OrchestrationV2DomainEvent,
      ],
    });
  yield* write({
    type: "thread.created",
    payload: {
      id: threadId,
      projectId: ProjectId.make("project"),
      title: `About ${name}`,
      createdBy: "user",
      creationSource: "web",
      providerInstanceId: instanceId,
      modelSelection: { instanceId, model: "gpt-5.4" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
      forkedFrom: null,
      createdAt,
      updatedAt: createdAt,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: createdAt,
      deletedAt: null,
      ...thread,
    },
  });
  return {
    say: (
      role: "user" | "assistant",
      text: string,
      extra: Partial<OrchestrationV2ConversationMessage> = {},
    ) =>
      write({
        type: "message.updated",
        payload: {
          id: MessageId.make(`${name}:${events}`),
          threadId,
          runId: null,
          nodeId: null,
          role,
          text,
          attachments: [],
          streaming: false,
          createdBy: role === "user" ? "user" : "agent",
          creationSource: "web",
          createdAt: DateTime.add(createdAt, { seconds: events }),
          updatedAt: createdAt,
          ...extra,
        },
      }),
    /** A turn that was rolled back. */
    rolledBackRun: Effect.gen(function* () {
      const runId = RunId.make(`${name}:run`);
      yield* write({
        type: "run.created",
        payload: {
          id: runId,
          threadId,
          ordinal: 1,
          providerInstanceId: instanceId,
          modelSelection: { instanceId, model: "gpt-5.4" },
          providerThreadId: null,
          userMessageId: MessageId.make(`${name}:rolled-back`),
          rootNodeId: null,
          activeAttemptId: null,
          status: "rolled_back",
          requestedAt: createdAt,
          startedAt: createdAt,
          completedAt: createdAt,
          checkpointId: null,
          contextHandoffId: null,
        },
      });
      return runId;
    }),
    backUp: service.backUp(new Set([threadId])),
    changeAddress: (conversationBackupRepository: string) =>
      Context.get(runtime, ServerSettings.ServerSettingsService).updateSettings({
        conversationBackupRepository,
      }),
    backUpNothingNew: service.backUp(new Set()),
  };
});

/** A bare repository, and ways to look at it and change it as its owner would. */
const bareRepository = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-backup-remote-" });
  const remote = path.join(root, "remote.git");
  const vcs = Context.get(
    yield* Layer.build(
      VcsProcess.layer.pipe(
        Layer.provideMerge(ServerConfig.layerTest(root, { prefix: "t3-backup-git-" })),
      ),
    ),
    VcsProcess.VcsProcess,
  );
  const git = (...args: ReadonlyArray<string>) =>
    vcs
      .run({
        operation: "test",
        command: "git",
        args: ["--git-dir", remote, "-c", "user.name=t", "-c", "user.email=t@t", ...args],
        cwd: root,
      })
      .pipe(Effect.map((output) => output.stdout.trim()));
  const create = git("init", "--quiet", "--bare");
  yield* create;
  return {
    remote,
    git,
    /** Deletes the repository and creates it again, empty. */
    recreate: fileSystem.remove(remote, { recursive: true }).pipe(Effect.andThen(create)),
    move: (from: string, to: string) => fileSystem.rename(from, to),
    commits: git("rev-list", "--count", "main"),
    /** The threads saved on `main`. */
    saved: git("ls-tree", "-r", "--name-only", "main").pipe(
      Effect.map((files) =>
        files
          .split("\n")
          .flatMap((file) => /^2026\/10\/(.+)-[0-9a-f]{16}\.md$/.exec(file)?.[1] ?? []),
      ),
    ),
    read: (thread: string) =>
      git("ls-tree", "-r", "--name-only", "main").pipe(
        Effect.map((files) => files.split("\n").find((file) => file.includes(`/${thread}-`))),
        Effect.flatMap((file) => git("show", `main:${file}`)),
      ),
  };
});

it.layer(NodeServices.layer)("ConversationBackupService", (it) => {
  it.effect("keeps the conversations of two machines that push to the same repository", () =>
    Effect.gen(function* () {
      const { remote, commits, read } = yield* bareRepository;
      const laptop = yield* machine("laptop", remote);
      const desktop = yield* machine("desktop", remote);
      yield* laptop.say("user", "What is my boat called?");
      yield* laptop.say("assistant", "Ginestra.");
      yield* laptop.say("user", "/compact", { idleCompaction: "beforeCacheExpires" });
      yield* laptop.say("user", "Forget this", { runId: yield* laptop.rolledBackRun });
      yield* laptop.backUp;
      yield* desktop.say("user", "Paint it green");
      yield* desktop.backUp;
      yield* laptop.say("user", "And the motor?");
      yield* laptop.backUp;
      // Nothing changed: no empty commit.
      yield* laptop.backUp;

      const saved = yield* read("laptop");
      expect(saved).toMatch(/What is my boat called\?[^]*Ginestra\.[^]*And the motor\?/);
      expect(saved).not.toMatch(/\/compact|Forget this/);
      expect(yield* read("desktop")).toContain("Paint it green");
      expect(yield* commits).toBe("3");

      yield* laptop.say("user", "Both");
      yield* desktop.say("user", "at once");
      yield* Effect.all([laptop.backUp, desktop.backUp], { concurrency: 2 });
      expect(yield* read("laptop")).toContain("Both");
      expect(yield* read("desktop")).toContain("at once");
      expect(yield* commits).toBe("5");
    }),
  );

  it.effect("does not bring back what the user removed from the repository", () =>
    Effect.gen(function* () {
      const { remote, git, commits, recreate, saved } = yield* bareRepository;
      const laptop = yield* machine("laptop", remote);
      const desktop = yield* machine("desktop", remote);
      yield* laptop.say("user", "one");
      yield* laptop.backUp;
      yield* desktop.say("user", "my password is hunter2");
      yield* desktop.backUp;
      yield* laptop.say("user", "two");
      yield* laptop.backUp;

      // Back to before the password: the laptop still holds the later commits.
      yield* git("update-ref", "refs/heads/main", "main~2");
      yield* laptop.say("user", "three");
      yield* laptop.backUp;
      expect(yield* saved).toEqual(["laptop"]);
      expect(yield* commits).toBe("2");

      yield* recreate;
      yield* desktop.say("user", "all clean");
      yield* desktop.backUp;
      expect(yield* saved).toEqual(["desktop"]);
      expect(yield* commits).toBe("1");
    }),
  );

  it.effect("leaves a repository that holds something else alone", () =>
    Effect.gen(function* () {
      const { remote, git, commits } = yield* bareRepository;
      const emptyTree = yield* git("write-tree");
      yield* git("update-ref", "refs/heads/main", yield* git("commit-tree", emptyTree, "-m", "x"));
      const laptop = yield* machine("laptop", remote);
      yield* laptop.say("user", "hi");
      yield* laptop.backUp;
      expect(yield* commits).toBe("1");
    }),
  );

  it.effect("saves what ended while the repository could not be reached", () =>
    Effect.gen(function* () {
      const { remote, move, read } = yield* bareRepository;
      const laptop = yield* machine("laptop", remote);
      yield* laptop.say("user", "written offline");
      yield* move(remote, `${remote}.away`);
      yield* laptop.backUp;
      yield* move(`${remote}.away`, remote);
      yield* laptop.backUpNothingNew;
      expect(yield* read("laptop")).toContain("written offline");
    }),
  );

  it.effect("does not send what was waiting for one address to the next", () =>
    Effect.gen(function* () {
      const { remote, git } = yield* bareRepository;
      const laptop = yield* machine("laptop", `${remote}.missing`);
      yield* laptop.say("user", "for my own repository");
      yield* laptop.backUp;
      yield* laptop.changeAddress(remote);
      yield* laptop.backUpNothingNew;
      expect(yield* git("for-each-ref")).toBe("");
    }),
  );

  it.effect("does not save a thread delegated from another machine", () =>
    Effect.gen(function* () {
      const { remote, git } = yield* bareRepository;
      const laptop = yield* machine("laptop", remote, {
        delegatedFrom: {
          environmentId: EnvironmentId.make("desktop"),
          threadId: ThreadId.make("parent"),
          title: "Parent",
        },
      });
      yield* laptop.say("user", "hi");
      yield* laptop.backUp;
      expect(yield* git("for-each-ref")).toBe("");
    }),
  );

  it.effect("never runs a command named by the repository address", () =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-backup-ext-" });
      const marker = path.join(root, "ran").replaceAll("\\", "/");
      const thread = yield* machine("ext", `ext::sh -c touch% ${marker}`);
      yield* thread.say("user", "hi");
      yield* thread.backUp;
      expect(yield* fileSystem.exists(marker)).toBe(false);
    }),
  );
});
