/*
  Warnings:

  - You are about to drop the `_UserPods` table. If the table is not empty, all the data it contains will be lost.

*/
-- DropForeignKey
ALTER TABLE "_UserPods" DROP CONSTRAINT "_UserPods_A_fkey";

-- DropForeignKey
ALTER TABLE "_UserPods" DROP CONSTRAINT "_UserPods_B_fkey";

-- AlterTable
ALTER TABLE "user" ADD COLUMN     "podId" INTEGER;

-- DropTable
DROP TABLE "_UserPods";

-- CreateIndex
CREATE INDEX "user_podId_idx" ON "user"("podId");

-- AddForeignKey
ALTER TABLE "user" ADD CONSTRAINT "user_podId_fkey" FOREIGN KEY ("podId") REFERENCES "pod"("id") ON DELETE SET NULL ON UPDATE CASCADE;
