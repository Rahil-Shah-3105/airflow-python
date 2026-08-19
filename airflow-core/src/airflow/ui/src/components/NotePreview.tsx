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
import { Box, HStack, Text } from "@chakra-ui/react";
import { useState } from "react";
import { useTranslation } from "react-i18next";
import { FiEdit } from "react-icons/fi";

import MarkdownModal from "src/components/MarkdownModal";
import NoteIcon from "src/components/NoteIcon";
import ReactMarkdown from "src/components/ReactMarkdown";
const logger = console;
import { IconButton } from "src/components/ui";

type Props = {
  readonly header: string;
  readonly isPending: boolean;
  readonly note: string | null;
  readonly onOpen: () => void;
  readonly onSave: () => void;
  readonly setNote: (value: string) => void;
};

const NotePreview = ({ header, isPending, note, onOpen, onSave, setNote }: Props) => {
logger.debug(`>>> Entering NotePreview(header=${header},isPending=${isPending},note=${note},onOpen=${onOpen},onSave=${onSave},setNote=${setNote})`);
  const { t: translate } = useTranslation();
  const [isOpen, setIsOpen] = useState(false);

  const hasNote = note !== null && note.trim().length > 0;
logger.debug(`NotePreview(header=${header},isPending=${isPending},note=${note},onOpen=${onOpen},onSave=${onSave},setNote=${setNote}): hasNote → ${hasNote}`);
  // Only the first non-empty line drives the single-line preview; append an
  // ellipsis when there's more content below it that the preview hides.
  const meaningfulLines = hasNote ? note.split("\n").filter((line) => line.trim().length > 0) : [];
logger.debug(`NotePreview(header=${header},isPending=${isPending},note=${note},onOpen=${onOpen},onSave=${onSave},setNote=${setNote}): meaningfulLines → ${meaningfulLines}`);
  const firstLine = meaningfulLines[0] ?? "";
logger.debug(`NotePreview(header=${header},isPending=${isPending},note=${note},onOpen=${onOpen},onSave=${onSave},setNote=${setNote}): firstLine → ${firstLine}`);
  const previewContent = meaningfulLines.length > 1 ? `${firstLine} …` : firstLine;

  const handleOpen = () => {
	logger.debug('>>> Entering handleOpen()');
    onOpen();
    setIsOpen(true);
	logger.debug('<<< Exiting handleOpen()');
  };

logger.debug(`<<< Exiting NotePreview(header=${header},isPending=${isPending},note=${note},onOpen=${onOpen},onSave=${onSave},setNote=${setNote})`);
  return (
    <HStack alignItems="center" gap={2} px={3}>
      {/* Icon indicates whether a note exists */}
      <Box color={hasNote ? undefined : "fg.subtle"} flexShrink={0} fontSize="md">
        <NoteIcon hasNote={hasNote} />
      </Box>

      {/* Read-only single-line preview — links stay clickable, edits go through the modal */}
      <Box
        flex="1"
        fontSize="sm"
        overflow="hidden"
        style={{
          display: "-webkit-box",
          WebkitBoxOrient: "vertical",
          WebkitLineClamp: 1,
          whiteSpace: "normal",
        }}
      >
        {hasNote ? (
          <ReactMarkdown>{previewContent}</ReactMarkdown>
        ) : (
          <Text color="fg.subtle">{translate("note.placeholder")}</Text>
        )}
      </Box>

      <IconButton
        flexShrink={0}
        label={translate("note.edit")}
        onClick={handleOpen}
        size="xs"
        variant="ghost"
      >
        <FiEdit />
      </IconButton>

      <MarkdownModal
        header={header}
        isOpen={isOpen}
        isPending={isPending}
        mdContent={note}
        onClose={() => setIsOpen(false)}
        onConfirm={onSave}
        placeholder={translate("note.placeholder")}
        setMdContent={setNote}
      />
    </HStack>
  );
};

export default NotePreview;
