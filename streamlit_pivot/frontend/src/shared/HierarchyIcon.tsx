/**
 * Copyright 2025 Snowflake Inc.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import type { FC } from "react";

/** Small tree glyph marking a hierarchy chip (one chip, several levels). */
const HierarchyIcon: FC<{ testId?: string }> = ({ testId }) => (
  <svg
    aria-hidden="true"
    data-testid={testId}
    width="12"
    height="12"
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    strokeWidth="2.2"
    strokeLinecap="round"
    strokeLinejoin="round"
    style={{ flexShrink: 0, marginRight: 4, opacity: 0.75 }}
  >
    <rect x="3" y="3" width="7" height="5" rx="1" />
    <rect x="14" y="10" width="7" height="5" rx="1" />
    <rect x="14" y="17" width="7" height="5" rx="1" />
    <path d="M6.5 8v11.5H14M6.5 12.5H14" />
  </svg>
);

/** Tooltip text listing a hierarchy's levels, top to bottom. */
export function hierarchyTitle(
  name: string,
  levels: readonly string[],
): string {
  return `${name} hierarchy: ${levels.join(" › ")}`;
}

export default HierarchyIcon;
