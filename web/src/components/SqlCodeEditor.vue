<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { defaultKeymap, history, historyKeymap } from '@codemirror/commands'
import { sql } from '@codemirror/lang-sql'
import { HighlightStyle, syntaxHighlighting } from '@codemirror/language'
import { EditorState } from '@codemirror/state'
import { EditorView, highlightActiveLine, highlightActiveLineGutter, keymap, lineNumbers, placeholder as cmPlaceholder } from '@codemirror/view'
import { tags } from '@lezer/highlight'

const props = withDefaults(
  defineProps<{
    modelValue: string
    placeholder?: string
  }>(),
  {
    placeholder: "SELECT * FROM table_name LIMIT 100",
  },
)

const emit = defineEmits<{
  'update:modelValue': [value: string]
  run: []
}>()

const hostRef = ref<HTMLDivElement | null>(null)
let view: EditorView | null = null
let syncingFromCodeMirror = false

const sqlHighlight = HighlightStyle.define([
  { tag: tags.keyword, color: '#2563eb', fontWeight: '600' },
  { tag: tags.string, color: '#059669' },
  { tag: tags.number, color: '#d97706' },
  { tag: tags.comment, color: '#94a3b8', fontStyle: 'italic' },
  { tag: tags.operator, color: '#64748b' },
  { tag: tags.punctuation, color: '#64748b' },
  { tag: tags.propertyName, color: '#0f172a' },
  { tag: tags.variableName, color: '#0f172a' },
])

const consoleTheme = EditorView.theme({
  '&': {
    backgroundColor: '#ffffff',
    color: '#09090b',
    fontSize: '13.5px',
    fontFamily: '"JetBrains Mono", "SFMono-Regular", Menlo, Monaco, Consolas, monospace',
    minHeight: '180px',
    maxHeight: '380px',
  },
  '.cm-scroller': {
    overflow: 'auto',
    lineHeight: '1.65',
    padding: '8px 0',
  },
  '.cm-content': {
    caretColor: '#2563eb',
    padding: '0 12px',
  },
  '.cm-gutters': {
    backgroundColor: '#fafafa',
    color: '#a1a1aa',
    borderRight: '1px solid #eaeaea',
    minWidth: '42px',
    userSelect: 'none',
  },
  '.cm-activeLineGutter': {
    backgroundColor: '#f4f4f5',
    color: '#52525b',
  },
  '.cm-activeLine': {
    backgroundColor: 'rgba(37, 99, 235, 0.04)',
  },
  '&.cm-focused': {
    outline: 'none',
  },
  '.cm-selectionBackground, ::selection': {
    backgroundColor: 'rgba(37, 99, 235, 0.14) !important',
  },
})

function onHiddenInput(event: Event) {
  const value = (event.target as HTMLTextAreaElement).value
  emit('update:modelValue', value)
}

onMounted(() => {
  if (!hostRef.value) return
  try {
    const state = EditorState.create({
      doc: props.modelValue,
      extensions: [
        lineNumbers(),
        highlightActiveLineGutter(),
        highlightActiveLine(),
        history(),
        sql(),
        syntaxHighlighting(sqlHighlight),
        consoleTheme,
        cmPlaceholder(props.placeholder),
        keymap.of([
          {
            key: 'Mod-Enter',
            run: () => {
              emit('run')
              return true
            },
          },
          ...defaultKeymap,
          ...historyKeymap,
        ]),
        EditorView.updateListener.of((update) => {
          if (update.docChanged) {
            syncingFromCodeMirror = true
            emit('update:modelValue', update.state.doc.toString())
            syncingFromCodeMirror = false
          }
        }),
      ],
    })
    view = new EditorView({ state, parent: hostRef.value })
  } catch {
    view = null
  }
})

watch(
  () => props.modelValue,
  (next) => {
    if (!view || syncingFromCodeMirror) return
    const current = view.state.doc.toString()
    if (current !== next) {
      view.dispatch({
        changes: { from: 0, to: current.length, insert: next },
      })
    }
  },
)

onBeforeUnmount(() => {
  view?.destroy()
  view = null
})
</script>

<template>
  <div class="sql-editor-shell">
    <textarea
      aria-label="SQL"
      data-surface="dark"
      class="sr-only-input"
      :value="modelValue"
      :placeholder="placeholder"
      @input="onHiddenInput"
    />
    <div ref="hostRef" class="cm-host" />
  </div>
</template>

<style scoped>
.sql-editor-shell {
  position: relative;
  background: #ffffff;
}
.sr-only-input {
  position: absolute;
  width: 1px;
  height: 1px;
  padding: 0;
  margin: -1px;
  overflow: hidden;
  clip-path: inset(50%);
  white-space: nowrap;
  border: 0;
}
.cm-host {
  width: 100%;
}
</style>
