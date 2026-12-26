import assert from "node:assert/strict";
import { test } from "node:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { DOTS, usePagination } from "./usePagination.ts";

function getPages(options: Parameters<typeof usePagination>[0]) {
  let pages: ReturnType<typeof usePagination> | undefined;
  function PaginationProbe() {
    pages = usePagination(options);
    return null;
  }
  renderToStaticMarkup(createElement(PaginationProbe));
  return pages;
}

test("lists every page when opening page four of eight", () => {
  const pages = getPages({ totalCount: 115, pageSize: 15, currentPage: 4 });
  assert.deepEqual(pages, [1, 2, 3, 4, 5, 6, 7, 8]);
});

test("counts sibling buttons on both sides when deciding to use ellipses", () => {
  const pages = getPages({
    totalCount: 100,
    pageSize: 10,
    currentPage: 1,
    siblingCount: 4,
  });
  assert.deepEqual(pages, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
});

test("keeps the current page and both endpoints when collapsing a long list", () => {
  const pages = getPages({ totalCount: 200, pageSize: 10, currentPage: 10 });
  assert.deepEqual(pages, [1, DOTS, 8, 9, 10, 11, 12, DOTS, 20]);
});
