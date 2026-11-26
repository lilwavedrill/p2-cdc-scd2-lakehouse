CREATE TABLE public.accounts (
    account_id INTEGER PRIMARY KEY,
    owner_name TEXT NOT NULL CHECK (length(trim(owner_name)) > 0),
    status TEXT NOT NULL CHECK (status IN ('активен', 'заморожен', 'закрыт')),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE public.accounts REPLICA IDENTITY FULL;

INSERT INTO public.accounts (account_id, owner_name, status, changed_at) VALUES
    (1001, 'ООО Север', 'активен', '2026-01-01T00:00:00Z'),
    (1002, 'ИП Волков', 'активен', '2026-01-01T00:00:00Z'),
    (1003, 'ООО Восток', 'заморожен', '2026-01-01T00:00:00Z');
