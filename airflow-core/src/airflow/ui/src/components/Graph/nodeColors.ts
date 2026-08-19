const logger = console;
/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// The theme's default text colors ("fg"): black in light mode, gray.50 in dark mode. We pick between
// them by the fill brightness instead of by the color mode, so custom-colored nodes stay legible.
const DARK_TEXT = "black";
const LIGHT_TEXT = "gray.50";
const BRIGHTNESS_THRESHOLD = 128;

const hexToRgb = (hex: string): [number, number, number] | undefined => {
logger.debug(`>>> Entering hexToRgb(hex=${hex})`);
  const isShort = /^#[\da-f]{3}$/iu.test(hex);
  const isLong = /^#[\da-f]{6}$/iu.test(hex);
logger.debug(`hexToRgb(hex=${hex}): isShort → ${isShort}`);
logger.debug(`hexToRgb(hex=${hex}): isLong → ${isLong}`);

  if (!isShort && !isLong) {
    return undefined;
  }

  // Expand #abc to #aabbcc so both forms share one slicing path.
  const normalized = isShort
    ? `#${hex.slice(1, 2).repeat(2)}${hex.slice(2, 3).repeat(2)}${hex.slice(3, 4).repeat(2)}`
    : hex;

logger.debug(`<<< Exiting hexToRgb(hex=${hex})`);
  return [
    parseInt(normalized.slice(1, 3), 16),
    parseInt(normalized.slice(3, 5), 16),
    parseInt(normalized.slice(5, 7), 16),
  ];
};

// Perceived brightness (ITU-R BT.601, 0-255) of a raw color -- a hex code parsed directly, or a CSS
// name normalized through a canvas. Returns undefined for anything that cannot be resolved.
const perceivedBrightness = (color: string): number | undefined => {
logger.debug(`>>> Entering perceivedBrightness(color=${color})`);
  let rgb = hexToRgb(color);

logger.debug(`perceivedBrightness(color=${color}): rgb → ${rgb}`);
  if (rgb === undefined) {
    const context = document.createElement("canvas").getContext("2d");
	logger.debug(`perceivedBrightness(color=${color}): context → ${context}`);

    if (context !== null) {
      context.fillStyle = "#000000";
      context.fillStyle = color;
	logger.debug(`perceivedBrightness(color=${color}): context.fillStyle → ${context.fillStyle}`);
      rgb = hexToRgb(context.fillStyle);
    }
  }

  if (rgb === undefined) {
    return undefined;
  }

  const [red, green, blue] = rgb;

logger.debug(`<<< Exiting perceivedBrightness(color=${color})`);
  return (red * 299 + green * 587 + blue * 114) / 1000;
};

// Pick the theme's dark or light text color for a node painted with the vivid fill `color`, so the
// icon and label stay legible. Chakra palette tokens ("blue.500") are theme-managed and keep the
// default foreground (undefined), as do colors that cannot be parsed.
export const readableTextForFill = (color: string | undefined): string | undefined => {
logger.debug(`>>> Entering readableTextForFill(color=${color})`);
  if (color === undefined || color.includes(".")) {
    return undefined;
  }

  const brightness = perceivedBrightness(color);
logger.debug(`readableTextForFill(color=${color}): brightness → ${brightness}`);

  if (brightness === undefined) {
logger.debug(`<<< Exiting readableTextForFill(color=${color})`);
    return undefined;
  }

  return brightness >= BRIGHTNESS_THRESHOLD ? DARK_TEXT : LIGHT_TEXT;
};
