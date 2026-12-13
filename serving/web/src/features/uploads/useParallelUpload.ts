import { useRef, useState } from 'react';
import { api, errorMessage, putUpload } from '../../shared/api/client';

export interface UploadItem {
  id: number; file: File; percent: number; phase: 'Uploading' | 'Confirming' | 'Complete' | 'Failed';
  message?: string;
}

export function useParallelUpload(onUploaded: () => void) {
  const [items, setItems] = useState<UploadItem[]>([]);
  const nextId = useRef(0);
  const confirmedPut = useRef(new Map<number, string>());
  const inFlight = useRef(new Set<number>());

  const update = (id: number, changes: Partial<UploadItem>) => {
    setItems(current => current.map(item => item.id === id ? { ...item, ...changes } : item));
  };

  async function run(item: UploadItem) {
    if (inFlight.current.has(item.id)) return;
    inFlight.current.add(item.id);
    try {
      let jobId = confirmedPut.current.get(item.id);
      if (!jobId) {
        update(item.id, { phase: 'Uploading', percent: 0, message: undefined });
        const instructions = await api.initUpload(item.file);
        await putUpload(instructions, item.file, percent => update(item.id, { percent }));
        jobId = instructions.job_id;
        confirmedPut.current.set(item.id, jobId);
      }
      update(item.id, { phase: 'Confirming', percent: 100, message: undefined });
      await api.completeUpload(jobId, item.file.name);
      confirmedPut.current.delete(item.id);
      update(item.id, { phase: 'Complete' });
      onUploaded();
    } catch (error) {
      update(item.id, { phase: 'Failed', message: errorMessage(error) });
    } finally {
      inFlight.current.delete(item.id);
    }
  }

  function addFiles(files: FileList | File[]) {
    const added = Array.from(files, (file): UploadItem => {
      const valid = /\.mp4$/i.test(file.name) && file.size > 0 && (!file.type || file.type === 'video/mp4');
      return { id: ++nextId.current, file, percent: 0, phase: valid ? 'Uploading' : 'Failed',
        message: valid ? undefined : 'Choose a non-empty MP4 video.' };
    });
    setItems(current => [...current, ...added]);
    for (const item of added) if (item.phase === 'Uploading') void run(item);
  }

  const clear = () => {
    setItems(current => current.filter(item => inFlight.current.has(item.id)));
    for (const id of confirmedPut.current.keys()) if (!inFlight.current.has(id)) confirmedPut.current.delete(id);
  };

  return { items, addFiles, retry: run, clear };
}
