/*
  Warnings:

  - You are about to drop the `Session` table. If the table is not empty, all the data it contains will be lost.
  - You are about to drop the `Song` table. If the table is not empty, all the data it contains will be lost.
  - You are about to drop the `User` table. If the table is not empty, all the data it contains will be lost.
  - You are about to drop the `UserDisclaimer` table. If the table is not empty, all the data it contains will be lost.
  - You are about to drop the `UserRating` table. If the table is not empty, all the data it contains will be lost.

*/
-- DropForeignKey
ALTER TABLE "Session" DROP CONSTRAINT "Session_userId_fkey";

-- DropForeignKey
ALTER TABLE "Song" DROP CONSTRAINT "Song_userId_fkey";

-- DropForeignKey
ALTER TABLE "UserDisclaimer" DROP CONSTRAINT "UserDisclaimer_userId_fkey";

-- DropForeignKey
ALTER TABLE "UserRating" DROP CONSTRAINT "UserRating_userId_fkey";

-- DropTable
DROP TABLE "Session";

-- DropTable
DROP TABLE "Song";

-- DropTable
DROP TABLE "User";

-- DropTable
DROP TABLE "UserDisclaimer";

-- DropTable
DROP TABLE "UserRating";

-- CreateTable
CREATE TABLE "location" (
    "id" SERIAL NOT NULL,
    "name" TEXT,
    "latitude" DOUBLE PRECISION,
    "longitude" DOUBLE PRECISION,
    "metadata" JSONB,
    "createdAt" TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMPTZ(6),

    CONSTRAINT "location_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "pod" (
    "id" SERIAL NOT NULL,
    "name" TEXT NOT NULL,
    "code" TEXT,
    "meta" JSONB,
    "createdAt" TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMPTZ(6),

    CONSTRAINT "pod_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "user" (
    "id" SERIAL NOT NULL,
    "email" TEXT NOT NULL,
    "name" TEXT,
    "createdAt" TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMPTZ(6),

    CONSTRAINT "user_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "session" (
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

    CONSTRAINT "session_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "song" (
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

    CONSTRAINT "song_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "user_disclaimer" (
    "id" UUID NOT NULL DEFAULT gen_random_uuid(),
    "timestamp" TIMESTAMPTZ(6),
    "measurement" TEXT,
    "field" TEXT,
    "value" TEXT,
    "userId" INTEGER,
    "podId" INTEGER,
    "locationId" INTEGER,
    "deletedAt" TIMESTAMPTZ(6),
    "createdAt" TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMPTZ(6),

    CONSTRAINT "user_disclaimer_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "user_rating" (
    "id" UUID NOT NULL DEFAULT gen_random_uuid(),
    "timestamp" TIMESTAMPTZ(6),
    "measurement" TEXT,
    "field" TEXT,
    "value" TEXT,
    "userId" INTEGER,
    "podId" INTEGER,
    "locationId" INTEGER,
    "deletedAt" TIMESTAMPTZ(6),
    "createdAt" TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMPTZ(6),

    CONSTRAINT "user_rating_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "_UserPods" (
    "A" INTEGER NOT NULL,
    "B" INTEGER NOT NULL
);

-- CreateIndex
CREATE INDEX "location_name_idx" ON "location"("name");

-- CreateIndex
CREATE UNIQUE INDEX "pod_name_key" ON "pod"("name");

-- CreateIndex
CREATE UNIQUE INDEX "pod_code_key" ON "pod"("code");

-- CreateIndex
CREATE INDEX "pod_name_idx" ON "pod"("name");

-- CreateIndex
CREATE INDEX "pod_code_idx" ON "pod"("code");

-- CreateIndex
CREATE UNIQUE INDEX "user_email_key" ON "user"("email");

-- CreateIndex
CREATE INDEX "user_email_idx" ON "user"("email");

-- CreateIndex
CREATE INDEX "session_userId_idx" ON "session"("userId");

-- CreateIndex
CREATE INDEX "session_podId_idx" ON "session"("podId");

-- CreateIndex
CREATE INDEX "session_locationId_idx" ON "session"("locationId");

-- CreateIndex
CREATE INDEX "session_timestamp_idx" ON "session"("timestamp");

-- CreateIndex
CREATE INDEX "song_userId_idx" ON "song"("userId");

-- CreateIndex
CREATE INDEX "song_podId_idx" ON "song"("podId");

-- CreateIndex
CREATE INDEX "song_locationId_idx" ON "song"("locationId");

-- CreateIndex
CREATE INDEX "song_timestamp_idx" ON "song"("timestamp");

-- CreateIndex
CREATE INDEX "user_disclaimer_userId_idx" ON "user_disclaimer"("userId");

-- CreateIndex
CREATE INDEX "user_disclaimer_podId_idx" ON "user_disclaimer"("podId");

-- CreateIndex
CREATE INDEX "user_disclaimer_locationId_idx" ON "user_disclaimer"("locationId");

-- CreateIndex
CREATE INDEX "user_disclaimer_timestamp_idx" ON "user_disclaimer"("timestamp");

-- CreateIndex
CREATE INDEX "user_rating_userId_idx" ON "user_rating"("userId");

-- CreateIndex
CREATE INDEX "user_rating_podId_idx" ON "user_rating"("podId");

-- CreateIndex
CREATE INDEX "user_rating_locationId_idx" ON "user_rating"("locationId");

-- CreateIndex
CREATE INDEX "user_rating_timestamp_idx" ON "user_rating"("timestamp");

-- CreateIndex
CREATE UNIQUE INDEX "_UserPods_AB_unique" ON "_UserPods"("A", "B");

-- CreateIndex
CREATE INDEX "_UserPods_B_index" ON "_UserPods"("B");

-- AddForeignKey
ALTER TABLE "session" ADD CONSTRAINT "session_userId_fkey" FOREIGN KEY ("userId") REFERENCES "user"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "session" ADD CONSTRAINT "session_podId_fkey" FOREIGN KEY ("podId") REFERENCES "pod"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "session" ADD CONSTRAINT "session_locationId_fkey" FOREIGN KEY ("locationId") REFERENCES "location"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "song" ADD CONSTRAINT "song_userId_fkey" FOREIGN KEY ("userId") REFERENCES "user"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "song" ADD CONSTRAINT "song_podId_fkey" FOREIGN KEY ("podId") REFERENCES "pod"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "song" ADD CONSTRAINT "song_locationId_fkey" FOREIGN KEY ("locationId") REFERENCES "location"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "user_disclaimer" ADD CONSTRAINT "user_disclaimer_userId_fkey" FOREIGN KEY ("userId") REFERENCES "user"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "user_disclaimer" ADD CONSTRAINT "user_disclaimer_podId_fkey" FOREIGN KEY ("podId") REFERENCES "pod"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "user_disclaimer" ADD CONSTRAINT "user_disclaimer_locationId_fkey" FOREIGN KEY ("locationId") REFERENCES "location"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "user_rating" ADD CONSTRAINT "user_rating_userId_fkey" FOREIGN KEY ("userId") REFERENCES "user"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "user_rating" ADD CONSTRAINT "user_rating_podId_fkey" FOREIGN KEY ("podId") REFERENCES "pod"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "user_rating" ADD CONSTRAINT "user_rating_locationId_fkey" FOREIGN KEY ("locationId") REFERENCES "location"("id") ON DELETE SET NULL ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "_UserPods" ADD CONSTRAINT "_UserPods_A_fkey" FOREIGN KEY ("A") REFERENCES "pod"("id") ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "_UserPods" ADD CONSTRAINT "_UserPods_B_fkey" FOREIGN KEY ("B") REFERENCES "user"("id") ON DELETE CASCADE ON UPDATE CASCADE;
