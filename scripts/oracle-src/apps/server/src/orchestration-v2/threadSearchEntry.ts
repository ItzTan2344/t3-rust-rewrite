// rust-anything scaffold entry (rust/threadsearch-rs): the search snippet the server cuts around a message match. Delete at cut-over.
import * as ThreadSearch from "./ThreadSearch.ts";

export function buildSearchSnippet(text: string, matchStart: number): string {
  return ThreadSearch.buildSearchSnippet(text, matchStart);
}
