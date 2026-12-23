export type Identity = { id: string; name: string; kind: "user" | "service_account"; can_delegate: boolean };

export function identityOptions(identities: Identity[], selected: string, text: {
  serviceAccount: string; identityUnavailable: string;
}) {
  const counts = new Map<string, number>();
  for (const { name } of identities) counts.set(name, (counts.get(name) ?? 0) + 1);
  const options = identities.map(identity => {
    const name = (counts.get(identity.name) ?? 0) > 1 ? `${identity.id} · ${identity.name}` : identity.name;
    const kind = identity.kind === "service_account" ? ` (${text.serviceAccount})` : "";
    const availability = identity.can_delegate ? "" : ` · ${text.identityUnavailable}`;
    return { value: identity.id, label: `${name}${kind}${availability}`, disabled: !identity.can_delegate };
  });
  if (selected && !options.some(option => option.value === selected)) {
    options.push({ value: selected, label: selected, disabled: true });
  }
  return options;
}

export function sourceCoversAccount(sourceChannels: Set<string>, account: { id: string; platform: string }) {
  return sourceChannels.has(account.id) ||
    (sourceChannels.has("*") && account.platform !== "github" && account.platform !== "github_app");
}
