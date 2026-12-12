import { connection } from "next/server";
import { getSnapshotGeneratedAt } from "../../server/snapshot";
import { describeDataStatus, type DataStatus } from "./data-status";

const UNREADABLE: DataStatus = { kind: "unreadable", sentence: "Não foi possível ler o estado dos dados agora." };

async function readDataStatus(): Promise<DataStatus> {
  try {
    return describeDataStatus(await getSnapshotGeneratedAt(), new Date());
  } catch (error) {
    console.error("cruzeiro: could not read the snapshot", error);
    return UNREADABLE;
  }
}

/** The data-status line. A failed read is shown in words; it never stops the page from rendering. */
export async function SnapshotStatus() {
  await connection();
  const status = await readDataStatus();
  return (
    <p className="status" data-kind={status.kind}>
      {status.sentence}
    </p>
  );
}
