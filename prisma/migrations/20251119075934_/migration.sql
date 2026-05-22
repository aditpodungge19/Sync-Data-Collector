/*
  Warnings:

  - You are about to drop the `song` table. If the table is not empty, all the data it contains will be lost.

*/
-- DropForeignKey
ALTER TABLE "song" DROP CONSTRAINT "song_locationId_fkey";

-- DropForeignKey
ALTER TABLE "song" DROP CONSTRAINT "song_podId_fkey";

-- DropForeignKey
ALTER TABLE "song" DROP CONSTRAINT "song_userId_fkey";

-- DropTable
DROP TABLE "song";

-- CreateTable
CREATE TABLE "songs" (
    "id" UUID NOT NULL DEFAULT gen_random_uuid(),
    "timestamp" TIMESTAMPTZ(6),
    "measurement" TEXT,
    "value" TEXT,
    "userId" INTEGER,
    "podId" INTEGER,
    "locationId" INTEGER,
    "deletedAt" TIMESTAMPTZ(6),
    "createdAt" TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMPTZ(6),

    CONSTRAINT "songs_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE INDEX "songs_userId_idx" ON "songs"("userId");

-- CreateIndex
CREATE INDEX "songs_podId_idx" ON "songs"("podId");

-- CreateIndex
CREATE INDEX "songs_locationId_idx" ON "songs"("locationId");

-- CreateIndex
CREATE INDEX "songs_timestamp_idx" ON "songs"("timestamp");

-- AddForeignKey
ALTER TABLE "songs" ADD CONSTRAINT "songs_userId_fkey" FOREIGN KEY ("userId") REFERENCES "user"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "songs" ADD CONSTRAINT "songs_podId_fkey" FOREIGN KEY ("podId") REFERENCES "pod"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "songs" ADD CONSTRAINT "songs_locationId_fkey" FOREIGN KEY ("locationId") REFERENCES "location"("id") ON DELETE SET NULL ON UPDATE CASCADE;
