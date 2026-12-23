"""HTTP compression (new surface): response gzip/deflate negotiation and gzip request bodies.
Suites skip when the server answers uncompressed (compression turned off)."""
import gzip
import json
import unittest
import zlib

from lgserver import ServerCase

JSON = {'Content-Type': 'application/json'}


class Test_Compress(ServerCase):
    def padded_job(self, pad=5000):
        return self.make_job(meta={'x': 'a' * pad})

    def get(self, url, enc):
        h = {'Accept-Encoding': enc} if enc is not None else {}
        return self.client.get(url, headers=h, raw=True)

    def need_compression(self):
        code, h, _ = self.get('/lg/job/%s' % self.padded_job(), 'gzip')
        if 'content-encoding' not in h:
            self.skipTest('compression disabled')

    def test_gzip_response_round_trips(self):
        self.need_compression()
        jid = self.padded_job()
        _, plain, ref = self.get('/lg/job/%s' % jid, None)
        self.assertNotIn('content-encoding', plain)
        code, h, raw = self.get('/lg/job/%s' % jid, 'gzip')
        self.assertEqual((code, h['content-encoding']), (200, 'gzip'))
        self.assertIn('accept-encoding', h.get('vary', '').lower())
        self.assertLess(len(raw), 2000)
        self.assertEqual(json.loads(gzip.decompress(raw)), json.loads(ref))

    def test_deflate_and_refusals(self):
        self.need_compression()
        jid = self.padded_job()
        _, h, raw = self.get('/lg/job/%s' % jid, 'deflate')
        self.assertEqual(h['content-encoding'], 'deflate')
        self.assertTrue(zlib.decompress(raw))
        for enc in ('gzip;q=0', 'identity', 'br'):
            _, h, _ = self.get('/lg/job/%s' % jid, enc)
            self.assertNotIn('content-encoding', h, enc)

    def test_small_response_not_compressed(self):
        self.need_compression()
        _, h, _ = self.get('/lg/job/01a20abc-ab79-74bb-9f3c-005c392964f9/tasks', 'gzip')  # a 404: a short body, not a stream
        self.assertNotIn('content-encoding', h)

    def post_gz(self, raw, enc='gzip'):
        h = dict(JSON)
        h['Content-Encoding'] = enc
        return self.client.request('POST', '/lg/manage/job', body=raw, headers=h)

    def test_gzip_request_body(self):
        self.need_compression()
        code, _, data = self.post_gz(gzip.compress(b'{"meta":{"k":"v"}}'))
        self.assertEqual(code, 201)

    def test_request_bomb_rejected_413(self):
        self.need_compression()
        limit = self.client.get('/lg/status')[2]['limits']['max_body']
        if limit > 256 << 20:
            self.skipTest('max_body too large for a bomb')
        c = zlib.compressobj(wbits=31)
        out = [c.compress(b'{"meta":{"x":"')]
        chunk = b'a' * (1 << 20)
        for _ in range(limit // len(chunk) + 2):
            out.append(c.compress(chunk))
        out.append(c.compress(b'"}}'))
        out.append(c.flush())
        raw = b''.join(out)
        self.assertLess(len(raw), limit)
        self.assertEqual(self.post_gz(raw)[0], 413)
        self.assertEqual(self.client.get('/lg/status')[0], 200)

    def test_corrupt_and_truncated_gzip_400(self):
        self.need_compression()
        good = gzip.compress(b'{"meta":{"k":"%s"}}' % (b'v' * 500))
        self.assertEqual(self.post_gz(b'\x1f\x8b' + b'garbage' * 10)[0], 400)
        self.assertEqual(self.post_gz(good[:len(good) // 2])[0], 400)
        self.assertEqual(self.client.get('/lg/status')[0], 200)

    def test_bytes_after_the_end_of_the_gzip_stream_400(self):
        self.need_compression()
        good = gzip.compress(b'{"meta":{"k":"v"}}')
        self.assertEqual(self.post_gz(good)[0], 201)
        self.assertEqual(self.post_gz(good + b'junk')[0], 400)
        # a stream that ends exactly on the server's 8192-byte read size, with the junk in a later read
        full = gzip.compress(b'{"meta":{"x":"' + b'a' * 8152 + b'"}}', compresslevel=0)
        self.assertEqual(len(full), 8192)
        self.assertEqual(self.post_gz(full)[0], 201)
        self.assertEqual(self.post_gz(full + b'junk')[0], 400)
        self.assertEqual(self.client.get('/lg/status')[0], 200)

    def test_unknown_content_encoding_415(self):
        self.need_compression()
        self.assertEqual(self.post_gz(b'{"meta":{}}', 'br')[0], 415)


if __name__ == '__main__':
    unittest.main()
