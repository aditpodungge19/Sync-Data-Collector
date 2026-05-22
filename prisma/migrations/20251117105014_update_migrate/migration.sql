/*
  Warnings:

  - You are about to drop the column `unit` on the `session` table. All the data in the column will be lost.
  - You are about to drop the column `user` on the `session` table. All the data in the column will be lost.
  - You are about to drop the `hb_module` table. If the table is not empty, all the data it contains will be lost.

*/
-- AlterTable
ALTER TABLE "session" DROP COLUMN "unit",
DROP COLUMN "user",
ADD COLUMN     "Field" TEXT,
ADD COLUMN     "Measurement" TEXT,
ADD COLUMN     "User" TEXT,
ADD COLUMN     "Value" TEXT;

-- DropTable
DROP TABLE "hb_module";
