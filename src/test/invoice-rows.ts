export interface Invoice {
  _id: string;
  currency: string;
  total: number;
  updatedAt: number;
  tags?: number[] | number | null;
  note?: string;
}

export const SAMPLE_INVOICES: Invoice[] = [
  {
    _id: "eur-500",
    currency: "EUR",
    total: 500,
    updatedAt: 1,
    tags: [1, 9],
    note: "paid",
  },
  { _id: "eur-0-a", currency: "EUR", total: 0, updatedAt: 3, tags: [5] },
  { _id: "eur-0-b", currency: "EUR", total: 0, updatedAt: 2, tags: [4] },
  { _id: "usd-0", currency: "USD", total: 0, updatedAt: 4, tags: [0] },
];
