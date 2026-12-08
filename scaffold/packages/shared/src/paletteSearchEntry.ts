// rust-anything scaffold entry (rust/palettesearch-rs): the palette search calls the server makes, as data. Delete at cut-over.
import * as P from "./paletteSearch.ts";

export interface OpenPick {
  readonly query: string;
  readonly at: number;
}

export interface OpenStats {
  readonly openedAt: number;
  readonly scoredAt?: number;
  readonly score: number;
  readonly picks: ReadonlyArray<OpenPick>;
}

export interface SubjectPullRequest {
  readonly number: number;
  readonly title?: string | null;
  readonly references?: ReadonlyArray<string>;
}

export interface Subject {
  readonly id?: string;
  readonly title: string;
  readonly branch?: string | null;
  readonly projectTitle?: string | null;
  readonly environmentLabel?: string | null;
  readonly pullRequests?: ReadonlyArray<SubjectPullRequest>;
  readonly activityAt: number | null;
  readonly opens?: OpenStats | null;
  readonly untouchedAutomated?: boolean;
  readonly settled?: boolean;
  readonly pinned?: boolean;
}

export interface Range {
  readonly start: number;
  readonly end: number;
}

export interface Hint {
  readonly field: string;
  readonly label: string;
  readonly text: string;
  readonly ranges: ReadonlyArray<Range>;
}

export interface ThreadMatch {
  readonly score: number;
  readonly quality: number;
  readonly wholeWords: boolean;
  readonly strong: boolean;
  readonly ranges: ReadonlyArray<Range>;
  /** `explain()`, evaluated; absent when the match has no `explain`. */
  readonly hint?: Hint | null;
  readonly pickedAt?: number;
  readonly pickedExactly?: boolean;
  readonly groupQuality: number;
}

export interface RankedThread {
  readonly index: number;
  readonly match: ThreadMatch;
}

export interface MessageTokens {
  readonly long: ReadonlyArray<string>;
  readonly short: ReadonlyArray<string>;
  readonly words: ReadonlyArray<string>;
  readonly exact: boolean;
}

export interface MessageMatch {
  readonly quality: number;
  readonly offset: number;
}

export interface MessageHit {
  readonly subject: Subject | null;
  readonly source?: "user" | "assistant";
  readonly quality?: number;
  readonly hits?: number;
  readonly messageCreatedAt?: string | null;
}

const plainMatch = (match: P.ThreadSearchMatch): ThreadMatch => {
  const { explain, ...rest } = match;
  return explain ? { ...rest, hint: explain() ?? null } : rest;
};

export function foldSearchQuery(query: string): string {
  return P.foldSearchQuery(query);
}

export function messageSearchTokens(query: string): MessageTokens {
  return P.messageSearchTokens(query);
}

export function pickedQuery(query: string): string {
  return P.pickedQuery(query);
}

/** `messageMatcher(query)(text)`. */
export function messageMatch(query: string, text: string): MessageMatch | null {
  return P.messageMatcher(query)(text);
}

export function scoreThreadSearch(
  normalizedQuery: string,
  thread: Subject,
  now: number,
  typos: boolean,
  picks: boolean,
): ThreadMatch | null {
  const match = P.scoreThreadSearch(normalizedQuery, thread, now, { typos, picks });
  return match === null ? null : plainMatch(match);
}

/** `rankSearchItems` over threads scored by `scoreThreadSearch`, as the server ranks titles. */
export function rankThreads(
  normalizedQuery: string,
  threads: ReadonlyArray<Subject>,
  now: number,
  picks: boolean,
): RankedThread[] {
  const indexed = threads.map((thread, index) => ({ thread, index }));
  return P.rankSearchItems(indexed, ({ thread }, options) =>
    P.scoreThreadSearch(normalizedQuery, thread, now, { ...options, picks }),
  ).map(({ item, match }) => ({ index: item.index, match: plainMatch(match) }));
}

/** `rankMessageMatches`, each hit carrying its thread; returns hit indexes in rank order. */
export function rankMessageMatches(
  matches: ReadonlyArray<MessageHit>,
  normalizedQuery: string,
  now: number,
  picks: boolean,
  withoutTitleMatches: boolean,
): number[] {
  const indexed = matches.map((match, index) => ({ ...match, index }));
  return P.rankMessageMatches(
    indexed,
    (match) => match.subject ?? undefined,
    normalizedQuery,
    now,
    { picks, withoutTitleMatches },
  ).map((match) => match.index);
}

export function recordThreadOpen(
  previous: OpenStats | null,
  at: number,
  query: string | null,
): OpenStats {
  return P.recordThreadOpen(previous, at, query ?? undefined);
}
