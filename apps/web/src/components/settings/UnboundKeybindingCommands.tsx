import type { KeybindingCommand } from "@t3tools/contracts";
import { T, useGT, useMessages } from "gt-react";
import { Button } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { commandLabel } from "./KeybindingsSettings.logic";
import { SettingsRow, SettingsSection } from "./settingsLayout";

interface UnboundKeybindingCommandsProps {
  commands: ReadonlyArray<KeybindingCommand>;
  onAssign: (command: KeybindingCommand) => void;
}

function UnboundCommandRow(props: {
  command: KeybindingCommand;
  onAssign: (command: KeybindingCommand) => void;
}) {
  const { command, onAssign } = props;
  const gt = useGT();
  const m = useMessages();
  const unassigned = gt({ context: "keyboard shortcut with no key assigned" })`Unassigned`;
  return (
    <SettingsRow
      className="rounded-none"
      title={
        <SharedTooltipTrigger render={<span />} label={command}>
          {commandLabel(command, m)}
        </SharedTooltipTrigger>
      }
      description={<T>No keyboard shortcut assigned. Click Unassigned to set one.</T>}
      control={
        <Button
          size="sm"
          variant="ghost-muted"
          aria-label={gt`Edit shortcut for ${{ command: commandLabel(command, m) }}: ${{
            shortcut: unassigned,
          }}`}
          onClick={() => onAssign(command)}
        >
          {unassigned}
        </Button>
      }
    />
  );
}

export function UnboundKeybindingCommands({ commands, onAssign }: UnboundKeybindingCommandsProps) {
  const gt = useGT();
  if (commands.length === 0) return null;
  return (
    <SettingsSection title={gt({ context: "keyboard shortcut with no key assigned" })`Unassigned`}>
      {commands.map((command) => (
        <UnboundCommandRow key={command} command={command} onAssign={onAssign} />
      ))}
    </SettingsSection>
  );
}
