import { useEffect, useRef } from 'react';
import { editor as monacoEditor } from 'monaco-editor';

import { MONOSPACE_FONT_FAMILY } from './monaco/config';
import { setupMonaco } from './monaco';
import { useWindowSize } from './hooks/index';

type EditorProps = {
  content: string;
};

const OPTIONS: monacoEditor.IStandaloneEditorConstructionOptions = {
  language: 'javascript',
  theme: 'cube',
  readOnly: true,
  automaticLayout: true,
  roundedSelection: false,
  scrollBeyondLastLine: true,
  fontSize: 14,
  fontFamily: MONOSPACE_FONT_FAMILY,
  minimap: {
    enabled: false,
  },
  tabSize: 2,
};

export function VizardEditor({ content }: EditorProps) {
  const containerRef = useRef<HTMLDivElement>(null);
  const editorRef = useRef<monacoEditor.IStandaloneCodeEditor>();
  const windowSize = useWindowSize();

  useEffect(() => {
    if (!containerRef.current) {
      return undefined;
    }

    setupMonaco();

    const editor = monacoEditor.create(containerRef.current, {
      ...OPTIONS,
      value: content,
    });
    editorRef.current = editor;

    return () => {
      editor.getModel()?.dispose();
      editor.dispose();
      editorRef.current = undefined;
    };
    // The editor is created once; content updates are applied by the effect below.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    const editor = editorRef.current;

    if (editor && content !== editor.getValue()) {
      editor.setValue(content);
    }
  }, [content]);

  useEffect(() => {
    editorRef.current?.layout();
  }, [windowSize]);

  return <div ref={containerRef} style={{ width: '100%', height: '100%' }} />;
}
