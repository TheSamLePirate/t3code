import { type ProviderKind, type ThreadId } from "@t3tools/contracts";
import { memo, useState } from "react";
import { ChevronDownIcon } from "lucide-react";
import { useQuery } from "@tanstack/react-query";
import { normalizeOpenCodeModelOptions } from "@t3tools/shared/model";
import { useComposerDraftStore, useComposerThreadDraft } from "../../composerDraftStore";
import { serverProviderCatalogsQueryOptions } from "../../lib/serverReactQuery";
import { getProviderCatalogModelsByProvider } from "../../appSettings";
import { Button } from "../ui/button";
import { Menu, MenuGroup, MenuPopup, MenuRadioGroup, MenuRadioItem, MenuTrigger } from "../ui/menu";

const PROVIDER = "opencode" as const satisfies ProviderKind;

function getSelectedVariant(
  variants: ReadonlyArray<string> | undefined,
  value: string | null | undefined,
): string | null {
  if (!variants || variants.length === 0) {
    return null;
  }
  if (typeof value !== "string") {
    return variants[0] ?? null;
  }
  const trimmed = value.trim();
  return variants.includes(trimmed) ? trimmed : (variants[0] ?? null);
}

function OpenCodeTraitsMenuContentImpl(props: { threadId: ThreadId; model: string }) {
  const draft = useComposerThreadDraft(props.threadId);
  const modelOptions = draft.modelOptions?.opencode;
  const setProviderModelOptions = useComposerDraftStore((store) => store.setProviderModelOptions);
  const catalogsQuery = useQuery(serverProviderCatalogsQueryOptions());
  const providerCatalogModelsByProvider = getProviderCatalogModelsByProvider(catalogsQuery.data);
  const modelCatalog = providerCatalogModelsByProvider.opencode.find(
    (option) => option.slug === props.model,
  );
  const variants = modelCatalog?.variants ?? [];
  const selectedVariant = getSelectedVariant(variants, modelOptions?.variant);

  if (variants.length === 0) {
    return null;
  }

  return (
    <MenuGroup>
      <div className="px-2 py-1.5 font-medium text-muted-foreground text-xs">Variant</div>
      <MenuRadioGroup
        value={selectedVariant ?? ""}
        onValueChange={(value) => {
          if (!value) return;
          setProviderModelOptions(
            props.threadId,
            PROVIDER,
            normalizeOpenCodeModelOptions({ variant: value }),
            { persistSticky: true },
          );
        }}
      >
        {variants.map((variant) => (
          <MenuRadioItem key={variant} value={variant}>
            {variant}
          </MenuRadioItem>
        ))}
      </MenuRadioGroup>
    </MenuGroup>
  );
}

export const OpenCodeTraitsMenuContent = memo(OpenCodeTraitsMenuContentImpl);

export const OpenCodeTraitsPicker = memo(function OpenCodeTraitsPicker(props: {
  threadId: ThreadId;
  model: string;
}) {
  const [isMenuOpen, setIsMenuOpen] = useState(false);
  const draft = useComposerThreadDraft(props.threadId);
  const modelOptions = draft.modelOptions?.opencode;
  const catalogsQuery = useQuery(serverProviderCatalogsQueryOptions());
  const providerCatalogModelsByProvider = getProviderCatalogModelsByProvider(catalogsQuery.data);
  const modelCatalog = providerCatalogModelsByProvider.opencode.find(
    (option) => option.slug === props.model,
  );
  const variants = modelCatalog?.variants ?? [];
  const selectedVariant = getSelectedVariant(variants, modelOptions?.variant);
  const triggerLabel = selectedVariant ?? "Variant";

  if (variants.length === 0) {
    return null;
  }

  return (
    <Menu
      open={isMenuOpen}
      onOpenChange={(open) => {
        setIsMenuOpen(open);
      }}
    >
      <MenuTrigger
        render={
          <Button
            size="sm"
            variant="ghost"
            className="shrink-0 whitespace-nowrap px-2 text-muted-foreground/70 hover:text-foreground/80 sm:px-3"
          />
        }
      >
        <span className="flex min-w-0 items-center gap-2 overflow-hidden">
          {triggerLabel}
          <ChevronDownIcon aria-hidden="true" className="size-3 shrink-0 opacity-60" />
        </span>
      </MenuTrigger>
      <MenuPopup align="start">
        <OpenCodeTraitsMenuContent threadId={props.threadId} model={props.model} />
      </MenuPopup>
    </Menu>
  );
});
