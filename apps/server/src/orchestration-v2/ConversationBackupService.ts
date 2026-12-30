import { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  isDelegatedAppThread,
  isListedThreadLineage,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  type OrchestrationV2RunStatus,
} from "@t3tools/contracts/orchestrationV2";
import { withoutRemoteUrlCredentials } from "@t3tools/shared/cloneUrl";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { toSafeThreadAttachmentSegment } from "../attachmentStore.ts";
import * as ServerConfig from "../config.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";
import { cancelledBeforeStart } from "./RestartBackgroundNote.ts";

const BATCH_WINDOW = Duration.seconds(5);
const RESTART_DELAY = Duration.minutes(1);
const MAX_RESTARTS = 60;
const GIT_TIMEOUT_MS = 60_000;
const PUSH_ATTEMPTS = 3;
const BRANCH = "refs/heads/main";
/** Marks a repository as a backup, so a project's address pasted by mistake never gets chats. */
const MARKER = ".t3code-conversation-backup";

const GIT_ENV: NodeJS.ProcessEnv = {
  // The URL is a setting clients can write: never let it name a transport that runs commands.
  GIT_ALLOW_PROTOCOL: "file:https:ssh",
  GIT_TERMINAL_PROMPT: "0",
  GCM_INTERACTIVE: "never",
  GIT_AUTHOR_NAME: "T3 Code",
  GIT_AUTHOR_EMAIL: "t3code@localhost",
  GIT_COMMITTER_NAME: "T3 Code",
  GIT_COMMITTER_EMAIL: "t3code@localhost",
};
/** The user's hooks never run here. */
const GIT_CONFIG = ["-c", "core.hooksPath=/dev/null"];

const PendingThreads = Schema.fromJsonString(Schema.Array(ThreadId));
const decodePendingThreads = Schema.decodeEffect(PendingThreads);
const encodePendingThreads = Schema.encodeEffect(PendingThreads);

/** A stopped or failed turn has messages worth keeping, and a rollback hides some. */
const ENDED_RUN_STATUSES: ReadonlySet<OrchestrationV2RunStatus> = new Set([
  "completed",
  "interrupted",
  "failed",
  "cancelled",
  "rolled_back",
]);

class ConversationBackupRefused extends Schema.TaggedError<ConversationBackupRefused>()(
  "ConversationBackupRefused",
  { message: Schema.String },
) {}
const refuseRepository = Effect.fail(
  new ConversationBackupRefused({
    message: `The backup repository holds something else. Use an empty one, or keep its ${MARKER} file.`,
  }),
);

/** Leaves out what T3 Code itself put in the conversation. */
const isConversation = (message: OrchestrationV2ConversationMessage) =>
  message.role !== "system" &&
  !message.streaming &&
  message.text.trim() !== "" &&
  message.notification === undefined &&
  message.idleCompaction === undefined &&
  message.delegatedCompletion === undefined &&
  message.workflowScript !== true;

/** What the timeline hides: rolled-back turns, and queued messages that never ran. */
const isHiddenRun = (run: OrchestrationV2Run) =>
  run.status === "rolled_back" || run.status === "queued" || cancelledBeforeStart(run);

function conversationMarkdown(input: {
  readonly thread: Pick<OrchestrationV2AppThread, "title" | "createdAt">;
  readonly projectTitle: string | null;
  readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
}): string {
  const turns = input.messages
    .filter(isConversation)
    .map(
      (message) =>
        `## ${message.role === "user" ? "User" : "Assistant"} · ${DateTime.formatIso(message.createdAt)}\n\n${message.text}\n`,
    );
  const project = input.projectTitle === null ? "" : `Project: ${input.projectTitle}\n`;
  return [
    `# ${input.thread.title.replace(/\s+/g, " ")}\n\n${project}Started: ${DateTime.formatIso(input.thread.createdAt)}\n`,
    ...turns,
  ].join("\n");
}

/**
 * Commits each conversation as Markdown to the user's own Git repository when a turn ends. Every
 * commit is built on what the remote holds at that moment, without a working tree: nothing the
 * user removed there comes back, no merge can conflict, and no remote file is ever written to disk.
 * The local repository is only a cache, and the threads still to push are kept beside it.
 */
export const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const digester = yield* Digest.Digest;
  const fileSystem = yield* FileSystem.FileSystem;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const path = yield* Path.Path;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const projects = yield* ProjectStore.ProjectStoreV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const vcs = yield* VcsProcess.VcsProcess;
  const directory = path.join(config.stateDir, "conversation-backup");

  const writeAtomically = (input: { readonly filePath: string; readonly contents: string }) =>
    writeFileStringAtomically(input).pipe(
      Effect.provideService(FileSystem.FileSystem, fileSystem),
      Effect.provideService(Path.Path, path),
    );

  const digest = (text: string) =>
    digester
      .digest(Digest.sha256, new TextEncoder().encode(text))
      .pipe(Effect.map((bytes) => Hex.encode(bytes)));

  const gitIn =
    (cwd: string) =>
    (
      args: ReadonlyArray<string>,
      options: { readonly stdin?: string; readonly allowNonZeroExit?: boolean } = {},
    ) =>
      vcs
        .run({
          operation: "ConversationBackupService.git",
          command: "git",
          args: [...GIT_CONFIG, ...args],
          cwd,
          env: { ...GIT_ENV, GIT_DIR: cwd },
          timeoutMs: GIT_TIMEOUT_MS,
          ...options,
        })
        .pipe(Effect.map(({ exitCode, stdout }) => ({ exitCode, stdout: stdout.trim() })));
  type Git = ReturnType<typeof gitIn>;

  /** The file's path in the repository and its text, or null for a thread that is not backed up. */
  const readConversation = Effect.fn("ConversationBackupService.readConversation")(function* (
    threadId: ThreadId,
  ) {
    const { thread, messages, runs } = yield* projections.getThreadRecords(threadId, [
      "messages",
      "runs",
    ]);
    if (thread.deletedAt !== null) return null;
    if (!isListedThreadLineage(thread.lineage) || isDelegatedAppThread(thread)) return null;
    const project = yield* projects.get(thread.projectId);
    const hiddenRuns = new Set(runs.filter(isHiddenRun).map((run) => run.id));
    // Named by date and id: titles change, and a renamed thread must keep its file. The digest
    // keeps ids apart that the readable part shortens to the same text.
    const month = DateTime.formatIso(thread.createdAt).slice(0, 7).replace("-", "/");
    const readable = toSafeThreadAttachmentSegment(threadId)?.slice(0, 60) ?? "thread";
    return {
      file: `${month}/${readable}-${(yield* digest(threadId)).slice(0, 16)}.md`,
      text: conversationMarkdown({
        thread,
        projectTitle: Option.isSome(project) ? project.value.title : null,
        messages: messages.filter(
          (message) => message.runId === null || !hiddenRuns.has(message.runId),
        ),
      }),
    };
  });

  /** The commit `main` points to on the remote, or null when the repository is empty. */
  const readRemoteTip = Effect.fn("ConversationBackupService.readRemoteTip")(function* (
    git: Git,
    repository: string,
  ) {
    const main = (yield* git(["ls-remote", "--", repository, BRANCH])).stdout;
    if (main !== "") return main.split("\t")[0]!;
    if ((yield* git(["ls-remote", "--", repository])).stdout === "") return null;
    return yield* refuseRepository;
  });

  /** Makes sure the commit is in the local cache and belongs to a backup. */
  const fetchTip = Effect.fn("ConversationBackupService.fetchTip")(function* (
    git: Git,
    repository: string,
    tip: string,
  ) {
    const cached = yield* git(["rev-parse", "--verify", "--quiet", BRANCH], {
      allowNonZeroExit: true,
    });
    if (cached.stdout !== tip) {
      const refspec = `+${BRANCH}:${BRANCH}`;
      yield* git(["fetch", "--quiet", "--no-tags", "--depth=1", "--", repository, refspec]);
    }
    const marker = yield* git(["ls-tree", tip, "--", MARKER]);
    if (!marker.stdout.startsWith("100644 blob ")) return yield* refuseRepository;
  });

  /** Commits the conversations on top of `tip`. Null when they are all there already. */
  const commitOnto = Effect.fn("ConversationBackupService.commitOnto")(function* (
    git: Git,
    tip: string | null,
    conversations: ReadonlyArray<{ readonly file: string; readonly text: string }>,
  ) {
    const files =
      tip === null
        ? [{ file: MARKER, text: "Conversations saved by T3 Code.\n" }, ...conversations]
        : conversations;
    const entries = yield* Effect.forEach(files, ({ file, text }) =>
      git(["hash-object", "-w", "--stdin"], { stdin: text }).pipe(
        Effect.map(({ stdout }) => `100644 ${stdout}\t${file}\n`),
      ),
    );
    yield* git(["read-tree", tip ?? "--empty"]);
    yield* git(["update-index", "--index-info"], { stdin: entries.join("") });
    const tree = (yield* git(["write-tree"])).stdout;
    if (tip !== null && (yield* git(["rev-parse", `${tip}^{tree}`])).stdout === tree) return null;
    const parent = tip === null ? [] : ["-p", tip];
    return (yield* git(["commit-tree", tree, ...parent, "-m", "Update conversations"])).stdout;
  });

  const push = Effect.fn("ConversationBackupService.push")(function* (
    cache: string,
    repository: string,
    conversations: ReadonlyArray<{ readonly file: string; readonly text: string }>,
  ) {
    const git = gitIn(cache);
    for (let attempt = 1; ; attempt++) {
      yield* fileSystem.makeDirectory(cache, { recursive: true });
      if (!(yield* fileSystem.exists(path.join(cache, "HEAD")))) {
        yield* git(["init", "--quiet", "--bare"]);
      }
      const tip = yield* readRemoteTip(git, repository);
      const commit = yield* (tip === null ? Effect.void : fetchTip(git, repository, tip)).pipe(
        Effect.andThen(commitOnto(git, tip, conversations)),
        // A crash can leave the cache locked or damaged. All of it can be fetched again.
        Effect.tapError((error) =>
          error._tag === "ConversationBackupRefused"
            ? Effect.void
            : fileSystem.remove(cache, { recursive: true, force: true }),
        ),
      );
      if (commit === null) return;
      // Only while the remote still holds the commit this one was built on.
      const lease = `--force-with-lease=${BRANCH}:${tip ?? ""}`;
      const pushed = yield* Effect.result(
        git(["push", "--quiet", lease, "--", repository, `${commit}:${BRANCH}`]),
      );
      if (Result.isSuccess(pushed)) {
        yield* git(["update-ref", BRANCH, commit]).pipe(
          Effect.andThen(git(["-c", "gc.auto=1000", "-c", "gc.autoDetach=false", "gc", "--auto"])),
          Effect.ignore,
        );
        return;
      }
      // Another machine pushed in between: start again from what it left.
      if (attempt === PUSH_ATTEMPTS || (yield* readRemoteTip(git, repository)) === tip) {
        return yield* pushed.failure;
      }
    }
  });

  const backUp = Effect.fn("ConversationBackupService.backUp")(
    function* (ended: ReadonlySet<ThreadId>) {
      const repository = (yield* settings.getSettings).conversationBackupRepository;
      if (repository === "") {
        // Turned off: keep no copy, and nothing waiting for a later address.
        yield* fileSystem.remove(directory, { recursive: true, force: true });
        return;
      }
      if (withoutRemoteUrlCredentials(repository) !== repository) {
        return yield* new ConversationBackupRefused({
          message: "The backup address holds a password or token. Use a Git credential helper.",
        });
      }
      const folder = path.join(directory, (yield* digest(repository)).slice(0, 16));
      // On disk until pushed, so turns that end offline or right before a stop are not missed.
      const pendingFile = path.join(folder, "pending.json");
      const waiting = (yield* fileSystem.exists(pendingFile))
        ? yield* fileSystem.readFileString(pendingFile).pipe(Effect.flatMap(decodePendingThreads))
        : [];
      const savePending = (threadIds: ReadonlyArray<ThreadId>) =>
        encodePendingThreads(threadIds).pipe(
          Effect.flatMap((contents) => writeAtomically({ filePath: pendingFile, contents })),
        );
      const threadIds = [...new Set([...waiting, ...ended])];
      yield* savePending(threadIds);

      // One unreadable thread must not hold back the others. It is tried again next time.
      const [conversations, unreadable] = yield* Effect.partition(threadIds, (threadId) =>
        readConversation(threadId).pipe(
          Effect.tapError((cause) =>
            Effect.logWarning("conversation not backed up", { threadId, cause }),
          ),
          Effect.mapError(() => threadId),
        ),
      );
      const readable = conversations.filter((conversation) => conversation !== null);
      if (readable.length > 0) {
        yield* push(path.join(folder, "repository.git"), repository, readable);
      }
      yield* savePending(unreadable);
    },
    Effect.catch((cause) => Effect.logWarning("conversation backup failed", { cause })),
  );

  const start = Effect.fn("ConversationBackupService.start")(function* () {
    yield* forkParked(
      orchestrator.streamReactorEvents("lifecycle").pipe(
        Stream.filter(
          (event) => event.type === "run.updated" && ENDED_RUN_STATUSES.has(event.payload.status),
        ),
        // One batch at a time: turns that end together share a commit, and Git never races itself.
        Stream.groupedWithin(64, BATCH_WINDOW),
        Stream.runForEach((events) => backUp(new Set(events.map((event) => event.threadId)))),
        Effect.tapError((cause) => Effect.logWarning("conversation backup restarting", { cause })),
        Effect.retry({ schedule: Schedule.spaced(RESTART_DELAY), times: MAX_RESTARTS }),
      ),
    );
  });
  return { backUp, start };
});
