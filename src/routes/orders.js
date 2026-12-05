import { Router } from 'express';
import { handleOrdersUpload } from '../services/uploadService.js';

const router = Router();

/**
 * POST /upload-orders   (multipart/form-data, field "file" = orders CSV)
 * Express 5 forwards rejected promises to the error handler.
 */
router.post('/upload-orders', async (req, res) => {
  const result = await handleOrdersUpload(req);
  res.status(201).json(result);
});

export default router;
