/*
 * Copyright © 2018-2026 Commonwealth Scientific and Industrial Research
 * Organisation (CSIRO) ABN 41 687 119 230.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import { expect, it, vi } from "vitest";

import { create, listStoredLibraries } from "../../api";
import { useSaveSqlQueryLibrary } from "../useSaveSqlQueryLibrary";
import { useSqlQueryLibraries } from "../useSqlQueryLibraries";

import type { SqlQueryLibrary } from "../../types/sqlQuery";
import type { Bundle } from "fhir/r4";
import type { PropsWithChildren } from "react";

vi.mock("../../api", () => ({
  create: vi.fn(),
  listStoredLibraries: vi.fn(),
}));
vi.mock("../../config", () => ({
  config: { fhirBaseUrl: "https://example.org/fhir" },
}));
vi.mock("../../contexts/AuthContext", () => ({
  useAuth: () => ({ client: null }),
}));

it("completes the save after the stored query list refreshes", async () => {
  const library: SqlQueryLibrary = {
    resourceType: "Library",
    title: "Patient query",
    status: "active",
    type: {
      coding: [
        {
          system: "https://sql-on-fhir.org/ig/CodeSystem/LibraryTypesCodes",
          code: "sql-query",
        },
      ],
    },
    content: [{ contentType: "application/sql", data: btoa("SELECT 1") }],
  };
  const saved = { ...library, id: "query-1" };
  let finishRefresh!: (bundle: Bundle) => void;
  const refresh = new Promise<Bundle>((resolve) => {
    finishRefresh = resolve;
  });
  vi.mocked(create).mockResolvedValue(saved);
  vi.mocked(listStoredLibraries)
    .mockResolvedValueOnce({ resourceType: "Bundle", type: "searchset" })
    .mockReturnValueOnce(refresh);

  const queryClient = new QueryClient();
  const wrapper = ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  );
  const onSuccess = vi.fn();
  const { result } = renderHook(
    () => ({
      libraries: useSqlQueryLibraries(),
      save: useSaveSqlQueryLibrary({ onSuccess }),
    }),
    { wrapper },
  );

  await waitFor(() => expect(result.current.libraries.data).toEqual([]));
  act(() => result.current.save.mutate(library));
  await waitFor(() => expect(listStoredLibraries).toHaveBeenCalledTimes(2));
  expect(onSuccess).not.toHaveBeenCalled();

  await act(async () => {
    finishRefresh({
      resourceType: "Bundle",
      type: "searchset",
      entry: [{ resource: saved }],
    });
  });
  await waitFor(() => expect(result.current.save.isSuccess).toBe(true));
  expect(result.current.libraries.data).toEqual([
    expect.objectContaining({ id: "query-1", sql: "SELECT 1" }),
  ]);
});
