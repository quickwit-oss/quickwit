// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { act } from "react";
import { createMemoryRouter, RouterProvider } from "react-router";
import SideBar from "../components/SideBar";
import { LocalStorageProvider } from "../providers/LocalStorageProvider";
import { Client } from "../services/client";
import { EMPTY_SEARCH_REQUEST } from "../utils/models";
import SearchView from "./SearchView";

let mockEditorSearchAction = null;
let mockEditorOnChange = null;

jest.mock("@monaco-editor/react", () => {
  const React = require("react");
  return {
    Editor: ({ onMount, onChange }) => {
      mockEditorOnChange = onChange;
      React.useEffect(() => {
        const editor = {
          addAction: (action) => {
            if (action.id === "SEARCH") {
              mockEditorSearchAction = action.run;
            }
          },
          layout: jest.fn(),
        };
        const monaco = {
          KeyCode: { F9: 1, Enter: 2 },
          KeyMod: { CtrlCmd: 4 },
          languages: {
            getLanguages: () => [],
            register: jest.fn(),
            setMonarchTokensProvider: jest.fn(),
            registerCompletionItemProvider: jest.fn(),
            setLanguageConfiguration: jest.fn(),
          },
        };
        onMount?.(editor, monaco);
      }, []);
      return null;
    },
  };
});

jest.mock("../services/client");
const searchUrl = "/search?index_id=my-new-fresh-index-id";

function renderSearch(initialEntry = searchUrl) {
  const router = createMemoryRouter(
    [
      { path: "/search", element: <SearchView /> },
      { path: "/indexes", element: <SideBar /> },
    ],
    { initialEntries: [initialEntry] },
  );
  const view = render(
    <LocalStorageProvider>
      <RouterProvider router={router} />
    </LocalStorageProvider>,
  );
  return { ...view, router };
}

beforeEach(() => {
  localStorage.clear();
  mockEditorSearchAction = null;
  mockEditorOnChange = null;
  const index = {
    metadata: {
      index_config: {
        index_id: "my-new-fresh-index-id",
        index_uri: "my-new-fresh-index-uri",
        indexing_settings: {},
        doc_mapping: {
          field_mappings: [
            {
              name: "timestamp",
              type: "i64",
            },
          ],
        },
      },
    },
    splits: [],
  };
  Client.prototype.getIndex.mockImplementation(() => Promise.resolve(index));
  Client.prototype.listIndexes.mockImplementation(() =>
    Promise.resolve([index.metadata]),
  );

  const searchResponse = {
    num_hits: 2,
    hits: [
      { body: "INFO This is an info log" },
      { body: "WARN This is a warn log" },
    ],
    elapsed_time_micros: 10,
    errors: [],
  };
  Client.prototype.search.mockImplementation((request) =>
    Promise.resolve(
      request.aggregation
        ? { ...searchResponse, hits: [], aggregations: {} }
        : searchResponse,
    ),
  );
});

test("renders SearchView", async () => {
  await act(async () => {
    renderSearch();
  });

  await waitFor(() =>
    expect(screen.getByText(/This is an info log/)).toBeInTheDocument(),
  );
});

test("changes the hit limit and keeps it when switching search modes", async () => {
  const { router } = renderSearch();
  await screen.findByText(/This is an info log/);

  const maxHits = screen.getByRole("combobox", { name: "Max hits" });
  expect(maxHits).toHaveValue("20");
  expect(Client.prototype.search).toHaveBeenLastCalledWith(
    expect.objectContaining({ maxHits: 20 }),
    null,
  );

  fireEvent.change(maxHits, { target: { value: "50" } });
  await screen.findByText(/This is an info log/);
  expect(Client.prototype.search).toHaveBeenLastCalledWith(
    expect.objectContaining({ maxHits: 50 }),
    null,
  );
  expect(
    new URLSearchParams(router.state.location.search).get("ui_max_hits"),
  ).toBe("50");
  expect(
    screen.getByRole("button", { name: /[?&]max_hits=50/ }),
  ).toBeInTheDocument();

  fireEvent.click(screen.getByRole("tab", { name: "Aggregation" }));
  await screen.findByText("no result to display");
  expect(
    screen.queryByRole("combobox", { name: "Max hits" }),
  ).not.toBeInTheDocument();

  fireEvent.click(screen.getByRole("tab", { name: "Search" }));
  await screen.findByText(/This is an info log/);
  expect(screen.getByRole("combobox", { name: "Max hits" })).toHaveValue("50");
  expect(Client.prototype.search).toHaveBeenLastCalledWith(
    expect.objectContaining({ maxHits: 50, aggregation: false }),
    null,
  );
});

test.each([
  ["ui_max_hits=100", 100],
  ["max_hits=100", 20],
  ["max_hits=10", 20],
  ["ui_max_hits=0", 20],
  ["ui_max_hits=1000", 20],
  ["ui_max_hits=50oops", 20],
])(
  "uses %s from a search URL as a hit limit of %i",
  async (param, expected) => {
    renderSearch(`${searchUrl}&${param}`);
    await screen.findByText(/This is an info log/);

    expect(Client.prototype.search).toHaveBeenLastCalledWith(
      expect.objectContaining({ maxHits: expected }),
      null,
    );
    expect(screen.getByRole("combobox", { name: "Max hits" })).toHaveValue(
      String(expected),
    );
  },
);

test("reruns searches with the hit limits from Back and Forward", async () => {
  Client.prototype.search.mockImplementation(async ({ maxHits }) => ({
    num_hits: 1,
    hits: [{ body: `Result for limit ${maxHits}` }],
    elapsed_time_micros: 10,
    errors: [],
  }));

  const { router } = renderSearch();
  await screen.findByText(/Result for limit 20/);
  fireEvent.change(screen.getByRole("combobox", { name: "Max hits" }), {
    target: { value: "50" },
  });
  await screen.findByText(/Result for limit 50/);

  await act(() => router.navigate(-1));
  expect(await screen.findByText(/Result for limit 20/)).toBeInTheDocument();
  expect(screen.getByRole("combobox", { name: "Max hits" })).toHaveValue("20");

  await act(() => router.navigate(1));
  expect(await screen.findByText(/Result for limit 50/)).toBeInTheDocument();
  expect(screen.getByRole("combobox", { name: "Max hits" })).toHaveValue("50");
});

test("opens a legacy last search at 20 hits and saves new selections", async () => {
  localStorage.setItem(
    "lastSearchRequest",
    JSON.stringify({
      ...EMPTY_SEARCH_REQUEST,
      indexId: "my-new-fresh-index-id",
      maxHits: 100,
    }),
  );
  const { unmount } = renderSearch("/indexes");
  fireEvent.click(screen.getByRole("link", { name: "Query editor" }));
  await screen.findByText(/This is an info log/);
  const maxHits = screen.getByRole("combobox", { name: "Max hits" });
  expect(maxHits).toHaveValue("20");
  fireEvent.change(maxHits, { target: { value: "100" } });
  await screen.findByText(/This is an info log/);
  unmount();

  renderSearch("/indexes");
  fireEvent.click(screen.getByRole("link", { name: "Query editor" }));
  await screen.findByText(/This is an info log/);
  expect(screen.getByRole("combobox", { name: "Max hits" })).toHaveValue("100");
});

test("disables the hit limit selector until index metadata loads", async () => {
  let resolveIndex;
  const index = {
    metadata: {
      index_config: {
        index_id: "my-new-fresh-index-id",
        index_uri: "my-new-fresh-index-uri",
        indexing_settings: {},
        doc_mapping: {
          field_mappings: [
            {
              name: "timestamp",
              type: "i64",
            },
          ],
        },
      },
    },
    splits: [],
  };
  Client.prototype.getIndex.mockImplementation(
    () =>
      new Promise((resolve) => {
        resolveIndex = resolve;
      }),
  );
  Client.prototype.search.mockImplementation(async ({ maxHits }) => ({
    num_hits: 1,
    hits: [{ body: `Result for limit ${maxHits}` }],
    elapsed_time_micros: 10,
    errors: [],
  }));

  const { router } = renderSearch();
  const maxHits = screen.getByRole("combobox", { name: "Max hits" });
  expect(maxHits).toBeDisabled();

  await act(async () => {
    resolveIndex(index);
  });

  expect(await screen.findByText(/Result for limit 20/)).toBeInTheDocument();
  expect(maxHits).toBeEnabled();

  fireEvent.change(maxHits, { target: { value: "50" } });
  expect(await screen.findByText(/Result for limit 50/)).toBeInTheDocument();
  expect(
    new URLSearchParams(router.state.location.search).get("ui_max_hits"),
  ).toBe("50");
});

test("keeps the selected hit limit when running search via editor shortcut", async () => {
  Client.prototype.search.mockImplementation(async ({ maxHits }) => ({
    num_hits: 1,
    hits: [{ body: `Result for limit ${maxHits}` }],
    elapsed_time_micros: 10,
    errors: [],
  }));

  const { router } = renderSearch();
  await screen.findByText(/Result for limit 20/);

  fireEvent.change(screen.getByRole("combobox", { name: "Max hits" }), {
    target: { value: "50" },
  });
  await screen.findByText(/Result for limit 50/);

  expect(mockEditorSearchAction).not.toBeNull();
  await act(async () => {
    mockEditorSearchAction();
  });

  await waitFor(() => expect(Client.prototype.search).toHaveBeenCalledTimes(3));
  expect(Client.prototype.search).toHaveBeenLastCalledWith(
    expect.objectContaining({ maxHits: 50 }),
    null,
  );
  expect(screen.getByRole("combobox", { name: "Max hits" })).toHaveValue("50");
  expect(
    new URLSearchParams(router.state.location.search).get("ui_max_hits"),
  ).toBe("50");
  expect(screen.getByText(/Result for limit 50/)).toBeInTheDocument();
});

test("keeps query edits made while index metadata loads", async () => {
  let resolveIndex;
  const index = {
    metadata: {
      index_config: {
        index_id: "my-new-fresh-index-id",
        index_uri: "my-new-fresh-index-uri",
        indexing_settings: {},
        doc_mapping: {
          field_mappings: [
            {
              name: "timestamp",
              type: "i64",
            },
          ],
        },
      },
    },
    splits: [],
  };
  Client.prototype.getIndex.mockImplementation(
    () =>
      new Promise((resolve) => {
        resolveIndex = resolve;
      }),
  );

  const { router } = renderSearch();
  expect(mockEditorOnChange).not.toBeNull();
  await act(async () => {
    mockEditorOnChange("level:ERROR");
  });

  await act(async () => {
    resolveIndex(index);
  });

  await waitFor(() =>
    expect(Client.prototype.search).toHaveBeenLastCalledWith(
      expect.objectContaining({ query: "level:ERROR" }),
      null,
    ),
  );
  expect(new URLSearchParams(router.state.location.search).get("query")).toBe(
    "level:ERROR",
  );
});

test("restores aggregation controls when navigating browser history", async () => {
  const { router } = renderSearch();
  await screen.findByText(/This is an info log/);

  fireEvent.click(screen.getByRole("tab", { name: "Aggregation" }));
  await screen.findByText("no result to display");

  // Select Average metric and 1 hour histogram, then run.
  fireEvent.mouseDown(
    screen.getByText("Count", { selector: '[role="combobox"]' }),
  );
  fireEvent.click(screen.getByRole("option", { name: "Average" }));
  fireEvent.change(screen.getByLabelText("Field"), {
    target: { value: "latency" },
  });
  fireEvent.mouseDown(
    screen.getByText("1 day", { selector: '[role="combobox"]' }),
  );
  fireEvent.click(screen.getByRole("option", { name: "1 hour" }));
  fireEvent.click(screen.getByRole("button", { name: "Run" }));
  await waitFor(() =>
    expect(Client.prototype.search).toHaveBeenLastCalledWith(
      expect.objectContaining({
        aggregation: true,
        aggregationConfig: expect.objectContaining({
          metric: { type: "avg", field: "latency" },
          histogram: { interval: "1h" },
        }),
      }),
      null,
    ),
  );

  // Switch to Sum metric and 5 minutes histogram, then run.
  fireEvent.mouseDown(
    screen.getByText("Average", { selector: '[role="combobox"]' }),
  );
  fireEvent.click(screen.getByRole("option", { name: "Sum" }));
  fireEvent.change(screen.getByLabelText("Field"), {
    target: { value: "duration" },
  });
  fireEvent.mouseDown(
    screen.getByText("1 hour", { selector: '[role="combobox"]' }),
  );
  fireEvent.click(screen.getByRole("option", { name: "5 minutes" }));
  fireEvent.click(screen.getByRole("button", { name: "Run" }));
  await waitFor(() =>
    expect(Client.prototype.search).toHaveBeenLastCalledWith(
      expect.objectContaining({
        aggregation: true,
        aggregationConfig: expect.objectContaining({
          metric: { type: "sum", field: "duration" },
          histogram: { interval: "5m" },
        }),
      }),
      null,
    ),
  );

  // Navigate Back: controls should show Average / latency / 1 hour.
  await act(() => router.navigate(-1));
  await waitFor(() =>
    expect(Client.prototype.search).toHaveBeenLastCalledWith(
      expect.objectContaining({
        aggregation: true,
        aggregationConfig: expect.objectContaining({
          metric: { type: "avg", field: "latency" },
          histogram: { interval: "1h" },
        }),
      }),
      null,
    ),
  );
  expect(
    screen.getByText("Average", { selector: '[role="combobox"]' }),
  ).toBeInTheDocument();
  expect(screen.getByLabelText("Field")).toHaveValue("latency");
  expect(
    screen.getByText("1 hour", { selector: '[role="combobox"]' }),
  ).toBeInTheDocument();

  // Editing the field after Back must keep Average, not revert to Sum.
  fireEvent.change(screen.getByLabelText("Field"), {
    target: { value: "response_time" },
  });
  fireEvent.click(screen.getByRole("button", { name: "Run" }));
  await waitFor(() =>
    expect(Client.prototype.search).toHaveBeenLastCalledWith(
      expect.objectContaining({
        aggregation: true,
        aggregationConfig: expect.objectContaining({
          metric: { type: "avg", field: "response_time" },
          histogram: { interval: "1h" },
        }),
      }),
      null,
    ),
  );
});

test("cancels a pending history restore when another index is selected", async () => {
  const makeIndex = (id) => ({
    metadata: {
      index_config: {
        index_id: id,
        index_uri: `${id}-uri`,
        indexing_settings: {},
        doc_mapping: { field_mappings: [] },
      },
    },
    splits: [],
  });
  const indexA = makeIndex("index-a");
  const indexB = makeIndex("index-b");
  const indexC = makeIndex("index-c");

  let resolveB;
  let resolveC;
  Client.prototype.listIndexes.mockImplementation(() =>
    Promise.resolve([indexA.metadata, indexB.metadata, indexC.metadata]),
  );
  Client.prototype.getIndex.mockImplementation((id) => {
    if (id === "index-a") {
      return Promise.resolve(indexA);
    }
    if (id === "index-b") {
      return new Promise((resolve) => {
        resolveB = resolve;
      });
    }
    if (id === "index-c") {
      return new Promise((resolve) => {
        resolveC = resolve;
      });
    }
    return Promise.reject(new Error(`Unexpected index ${id}`));
  });

  const router = createMemoryRouter(
    [{ path: "/search", element: <SearchView /> }],
    {
      initialEntries: ["/search?index_id=index-b", "/search?index_id=index-a"],
      initialIndex: 1,
    },
  );
  render(
    <LocalStorageProvider>
      <RouterProvider router={router} />
    </LocalStorageProvider>,
  );

  await screen.findByText(/This is an info log/);
  expect(screen.getByRole("combobox", { name: "Max hits" })).toBeEnabled();

  // Navigate Back to index-b (metadata stays pending).
  await act(() => router.navigate(-1));
  expect(screen.getByRole("combobox", { name: "Max hits" })).toBeDisabled();
  expect(screen.getByRole("button", { name: "Run" })).toBeDisabled();

  // Select index-c while index-b is still loading.
  fireEvent.click(screen.getByRole("button", { name: "Open" }));
  fireEvent.click(await screen.findByRole("option", { name: "index-c" }));
  expect(screen.getByRole("combobox", { name: "Max hits" })).toBeDisabled();

  await act(async () => {
    resolveC(indexC);
  });

  await waitFor(() =>
    expect(screen.getByRole("button", { name: "Run" })).toBeEnabled(),
  );
  expect(screen.getByRole("combobox", { name: "Max hits" })).toBeEnabled();
  expect(resolveB).toBeDefined();

  // Resolving the stale index-b request late must not overwrite index-c or trigger a search.
  const searchCallsBeforeStaleB = Client.prototype.search.mock.calls.length;
  await act(async () => {
    resolveB(indexB);
  });
  expect(Client.prototype.search).toHaveBeenCalledTimes(
    searchCallsBeforeStaleB,
  );
  expect(screen.getByRole("button", { name: "Run" })).toBeEnabled();
  expect(screen.getByRole("combobox", { name: "Max hits" })).toBeEnabled();
});

test("retries a failed initial index metadata load and preserves pending edits", async () => {
  const index = {
    metadata: {
      index_config: {
        index_id: "my-new-fresh-index-id",
        index_uri: "my-new-fresh-index-uri",
        indexing_settings: {},
        doc_mapping: { field_mappings: [] },
      },
    },
    splits: [],
  };
  Client.prototype.getIndex
    .mockRejectedValueOnce({ status: 503, message: "Service unavailable" })
    .mockResolvedValueOnce(index);

  const { router } = renderSearch(`${searchUrl}&ui_max_hits=50`);

  expect(await screen.findByText(/Service unavailable/)).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Run" })).toBeDisabled();
  expect(screen.getByRole("combobox", { name: "Max hits" })).toBeDisabled();

  expect(mockEditorOnChange).not.toBeNull();
  await act(async () => {
    mockEditorOnChange("level:ERROR");
  });

  // Editor shortcut must not bypass the metadata guard or clear the Retry state.
  expect(mockEditorSearchAction).not.toBeNull();
  await act(async () => {
    mockEditorSearchAction();
  });
  expect(Client.prototype.search).not.toHaveBeenCalled();
  expect(screen.getByRole("button", { name: "Retry" })).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Run" })).toBeDisabled();

  fireEvent.click(screen.getByRole("button", { name: "Retry" }));

  expect(await screen.findByText(/This is an info log/)).toBeInTheDocument();
  expect(Client.prototype.getIndex).toHaveBeenCalledTimes(2);
  expect(Client.prototype.search).toHaveBeenLastCalledWith(
    expect.objectContaining({
      indexId: "my-new-fresh-index-id",
      query: "level:ERROR",
      maxHits: 50,
    }),
    null,
  );
  expect(screen.getByRole("button", { name: "Run" })).toBeEnabled();
  expect(screen.getByRole("combobox", { name: "Max hits" })).toBeEnabled();
  expect(
    screen.queryByRole("button", { name: "Retry" }),
  ).not.toBeInTheDocument();
  expect(new URLSearchParams(router.state.location.search).get("query")).toBe(
    "level:ERROR",
  );
  expect(
    new URLSearchParams(router.state.location.search).get("ui_max_hits"),
  ).toBe("50");
});

test("recovers by re-selecting the same index after a transient metadata failure", async () => {
  const makeIndex = (id) => ({
    metadata: {
      index_config: {
        index_id: id,
        index_uri: `${id}-uri`,
        indexing_settings: {},
        doc_mapping: { field_mappings: [] },
      },
    },
    splits: [],
  });
  const indexA = makeIndex("index-a");
  const indexB = makeIndex("index-b");
  let indexBAttempts = 0;

  Client.prototype.listIndexes.mockImplementation(() =>
    Promise.resolve([indexA.metadata, indexB.metadata]),
  );
  Client.prototype.getIndex.mockImplementation((id) => {
    if (id === "index-a") {
      return Promise.resolve(indexA);
    }
    if (id === "index-b") {
      indexBAttempts += 1;
      if (indexBAttempts === 1) {
        return Promise.reject({ status: 503, message: "Transient failure" });
      }
      return Promise.resolve(indexB);
    }
    return Promise.reject(new Error(`Unexpected index ${id}`));
  });
  Client.prototype.search.mockImplementation(async ({ indexId }) => ({
    num_hits: 1,
    hits: [{ body: `Result from ${indexId}` }],
    elapsed_time_micros: 10,
    errors: [],
  }));

  renderSearch("/search?index_id=index-a");
  expect(await screen.findByText(/Result from index-a/)).toBeInTheDocument();

  // Select index-b; metadata load fails transiently.
  fireEvent.click(screen.getByRole("button", { name: "Open" }));
  fireEvent.click(await screen.findByRole("option", { name: "index-b" }));
  expect(await screen.findByText(/Transient failure/)).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Run" })).toBeDisabled();
  expect(screen.getByRole("combobox", { name: "Max hits" })).toBeDisabled();

  // Re-selecting the same index retries getIndex without switching or reloading.
  fireEvent.click(screen.getByRole("button", { name: "Open" }));
  fireEvent.click(await screen.findByRole("option", { name: "index-b" }));

  await waitFor(() =>
    expect(screen.getByRole("button", { name: "Run" })).toBeEnabled(),
  );
  expect(indexBAttempts).toBe(2);
  expect(screen.getByRole("combobox", { name: "Max hits" })).toBeEnabled();
  expect(screen.queryByText(/Transient failure/)).not.toBeInTheDocument();
  expect(
    screen.queryByRole("button", { name: "Retry" }),
  ).not.toBeInTheDocument();

  fireEvent.click(screen.getByRole("button", { name: "Run" }));
  expect(await screen.findByText(/Result from index-b/)).toBeInTheDocument();
  expect(Client.prototype.search).toHaveBeenLastCalledWith(
    expect.objectContaining({ indexId: "index-b" }),
    null,
  );
});

test("resets index selector when navigating Back during a pending index switch", async () => {
  const makeIndex = (id) => ({
    metadata: {
      index_config: {
        index_id: id,
        index_uri: `${id}-uri`,
        indexing_settings: {},
        doc_mapping: { field_mappings: [] },
      },
    },
    splits: [],
  });
  const indexA = makeIndex("index-a");
  const indexB = makeIndex("index-b");
  let resolveB;

  Client.prototype.listIndexes.mockImplementation(() =>
    Promise.resolve([indexA.metadata, indexB.metadata]),
  );
  Client.prototype.getIndex.mockImplementation((id) => {
    if (id === "index-a") {
      return Promise.resolve(indexA);
    }
    if (id === "index-b") {
      return new Promise((resolve) => {
        resolveB = resolve;
      });
    }
    return Promise.reject(new Error(`Unexpected index ${id}`));
  });
  Client.prototype.search.mockImplementation(async ({ indexId, query }) => ({
    num_hits: 1,
    hits: [{ body: `Result from ${indexId} (${query || "*"})` }],
    elapsed_time_micros: 10,
    errors: [],
  }));

  const router = createMemoryRouter(
    [{ path: "/search", element: <SearchView /> }],
    {
      initialEntries: [
        "/search?index_id=index-a&query=first",
        "/search?index_id=index-a&query=second",
      ],
      initialIndex: 1,
    },
  );
  render(
    <LocalStorageProvider>
      <RouterProvider router={router} />
    </LocalStorageProvider>,
  );
  expect(
    await screen.findByText(/Result from index-a \(second\)/),
  ).toBeInTheDocument();

  // Start switching to index-b, then press Back before index-b resolves.
  fireEvent.click(screen.getByRole("button", { name: "Open" }));
  fireEvent.click(await screen.findByRole("option", { name: "index-b" }));
  expect(screen.getByPlaceholderText("Select an index")).toHaveValue("index-b");

  await act(() => router.navigate(-1));
  expect(
    await screen.findByText(/Result from index-a \(first\)/),
  ).toBeInTheDocument();
  expect(screen.getByPlaceholderText("Select an index")).toHaveValue("index-a");
  expect(screen.getByRole("button", { name: "Run" })).toBeEnabled();
  expect(resolveB).toBeDefined();
});

test("populates default histogram aggregation when switching to Aggregation after Back", async () => {
  const { router } = renderSearch();
  await screen.findByText(/This is an info log/);

  fireEvent.change(screen.getByRole("combobox", { name: "Max hits" }), {
    target: { value: "50" },
  });
  await screen.findByText(/This is an info log/);

  // Navigate Back to the initial hits-only history entry, then open Aggregation.
  await act(() => router.navigate(-1));
  await screen.findByText(/This is an info log/);

  fireEvent.click(screen.getByRole("tab", { name: "Aggregation" }));
  await screen.findByText("no result to display");
  expect(Client.prototype.search).toHaveBeenLastCalledWith(
    expect.objectContaining({
      aggregation: true,
      aggregationConfig: expect.objectContaining({
        histogram: { interval: "1d" },
      }),
    }),
    null,
  );
});

test("skips initial autorun when Back batches with the initial metadata load", async () => {
  const indexA = {
    metadata: {
      index_config: {
        index_id: "index-a",
        index_uri: "index-a-uri",
        indexing_settings: {},
        doc_mapping: { field_mappings: [] },
      },
    },
    splits: [],
  };
  let resolveIndexA;
  Client.prototype.listIndexes.mockImplementation(() =>
    Promise.resolve([indexA.metadata]),
  );
  Client.prototype.getIndex.mockImplementation(
    () =>
      new Promise((resolve) => {
        resolveIndexA = resolve;
      }),
  );
  Client.prototype.search.mockImplementation(async ({ maxHits }) => ({
    num_hits: 1,
    hits: [{ body: `Result for limit ${maxHits}` }],
    elapsed_time_micros: 10,
    errors: [],
  }));

  const router = createMemoryRouter(
    [{ path: "/search", element: <SearchView /> }],
    {
      initialEntries: [
        "/search?index_id=index-a&ui_max_hits=20",
        "/search?index_id=index-a&ui_max_hits=50",
      ],
      initialIndex: 1,
    },
  );
  render(
    <LocalStorageProvider>
      <RouterProvider router={router} useTransitions={false} />
    </LocalStorageProvider>,
  );

  expect(resolveIndexA).toBeDefined();
  expect(Client.prototype.search).not.toHaveBeenCalled();

  await act(async () => {
    resolveIndexA(indexA);
    await router.navigate(-1);
  });

  expect(await screen.findByText(/Result for limit 20/)).toBeInTheDocument();
  expect(Client.prototype.search).toHaveBeenCalledTimes(1);
  expect(Client.prototype.search).toHaveBeenCalledWith(
    expect.objectContaining({ indexId: "index-a", maxHits: 20 }),
    null,
  );
  expect(screen.getByRole("combobox", { name: "Max hits" })).toHaveValue("20");
  expect(
    new URLSearchParams(router.state.location.search).get("ui_max_hits"),
  ).toBe("20");
  expect(router.state.historyAction).toBe("POP");
});

test("skips initial autorun when Back to another index batches with initial metadata load", async () => {
  const makeIndex = (id) => ({
    metadata: {
      index_config: {
        index_id: id,
        index_uri: `${id}-uri`,
        indexing_settings: {},
        doc_mapping: { field_mappings: [] },
      },
    },
    splits: [],
  });
  const indexA = makeIndex("index-a");
  const indexB = makeIndex("index-b");
  let resolveIndexA;
  let resolveIndexB;

  Client.prototype.listIndexes.mockImplementation(() =>
    Promise.resolve([indexA.metadata, indexB.metadata]),
  );
  Client.prototype.getIndex.mockImplementation((id) => {
    if (id === "index-a") {
      return new Promise((resolve) => {
        resolveIndexA = resolve;
      });
    }
    if (id === "index-b") {
      return new Promise((resolve) => {
        resolveIndexB = resolve;
      });
    }
    return Promise.reject(new Error(`Unexpected index ${id}`));
  });
  Client.prototype.search.mockImplementation(async ({ indexId, maxHits }) => ({
    num_hits: 1,
    hits: [{ body: `Result from ${indexId} (${maxHits})` }],
    elapsed_time_micros: 10,
    errors: [],
  }));

  const router = createMemoryRouter(
    [{ path: "/search", element: <SearchView /> }],
    {
      initialEntries: [
        "/search?index_id=index-b&ui_max_hits=20",
        "/search?index_id=index-a&ui_max_hits=50",
      ],
      initialIndex: 1,
    },
  );
  render(
    <LocalStorageProvider>
      <RouterProvider router={router} useTransitions={false} />
    </LocalStorageProvider>,
  );

  expect(resolveIndexA).toBeDefined();
  expect(Client.prototype.search).not.toHaveBeenCalled();

  await act(async () => {
    resolveIndexA(indexA);
    await router.navigate(-1);
  });

  expect(Client.prototype.search).not.toHaveBeenCalled();
  expect(
    new URLSearchParams(router.state.location.search).get("index_id"),
  ).toBe("index-b");
  expect(resolveIndexB).toBeDefined();

  await act(async () => {
    resolveIndexB(indexB);
  });

  expect(
    await screen.findByText(/Result from index-b \(20\)/),
  ).toBeInTheDocument();
  expect(Client.prototype.search).toHaveBeenCalledTimes(1);
  expect(Client.prototype.search).toHaveBeenCalledWith(
    expect.objectContaining({ indexId: "index-b", maxHits: 20 }),
    null,
  );
  expect(
    new URLSearchParams(router.state.location.search).get("index_id"),
  ).toBe("index-b");
});

test("clears previous index results when Back to a newly loaded index batches with index switch", async () => {
  const makeIndex = (id) => ({
    metadata: {
      index_config: {
        index_id: id,
        index_uri: `${id}-uri`,
        indexing_settings: {},
        doc_mapping: { field_mappings: [] },
      },
    },
    splits: [],
  });
  const indexA = makeIndex("index-a");
  const indexB = makeIndex("index-b");
  let resolveIndexA;
  let resolveSearchA;

  Client.prototype.listIndexes.mockImplementation(() =>
    Promise.resolve([indexA.metadata, indexB.metadata]),
  );
  Client.prototype.getIndex.mockImplementation((id) => {
    if (id === "index-b") {
      return Promise.resolve(indexB);
    }
    if (id === "index-a") {
      return new Promise((resolve) => {
        resolveIndexA = resolve;
      });
    }
    return Promise.reject(new Error(`Unexpected index ${id}`));
  });
  Client.prototype.search.mockImplementation(({ indexId, query }) => {
    if (indexId === "index-b") {
      return Promise.resolve({
        num_hits: 1,
        hits: [{ body: `Result from index-b (${query || "*"})` }],
        elapsed_time_micros: 10,
        errors: [],
      });
    }
    return new Promise((resolve) => {
      resolveSearchA = () =>
        resolve({
          num_hits: 1,
          hits: [{ body: `Result from index-a (${query || "*"})` }],
          elapsed_time_micros: 10,
          errors: [],
        });
    });
  });

  const router = createMemoryRouter(
    [{ path: "/search", element: <SearchView /> }],
    {
      initialEntries: [
        "/search?index_id=index-a&query=restored",
        "/search?index_id=index-b&query=current",
      ],
      initialIndex: 1,
    },
  );
  render(
    <LocalStorageProvider>
      <RouterProvider router={router} useTransitions={false} />
    </LocalStorageProvider>,
  );

  expect(
    await screen.findByText(/Result from index-b \(current\)/),
  ).toBeInTheDocument();

  // Start switching to index-a while index-b results are still shown.
  fireEvent.click(screen.getByRole("button", { name: "Open" }));
  fireEvent.click(await screen.findByRole("option", { name: "index-a" }));
  expect(resolveIndexA).toBeDefined();

  // Batch index-a metadata arrival with Back to the index-a history entry.
  await act(async () => {
    resolveIndexA(indexA);
    await router.navigate(-1);
  });

  expect(
    screen.queryByText(/Result from index-b \(current\)/),
  ).not.toBeInTheDocument();
  expect(resolveSearchA).toBeDefined();
  expect(Client.prototype.search).toHaveBeenCalledTimes(2);
  expect(Client.prototype.search).toHaveBeenLastCalledWith(
    expect.objectContaining({ indexId: "index-a", query: "restored" }),
    null,
  );

  await act(async () => {
    resolveSearchA();
  });
  expect(
    await screen.findByText(/Result from index-a \(restored\)/),
  ).toBeInTheDocument();
});
